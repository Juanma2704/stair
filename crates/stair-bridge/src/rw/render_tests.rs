// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::ids::{ColumnName, ObjectName, TopicName, is_plain_identifier};
use crate::rw::spec::{ParseField, ParseType};
use crate::secret::SecretRef;
use crate::types::{ColumnType, Value};
use crate::write::WriteMode;

fn col(name: &str, ty: ColumnType) -> Column {
    Column::new(ColumnName::new(name), ty)
}

#[test]
fn completeness_parenthesizes_not_distinct() {
    let columns = [ColumnName::new("id"), ColumnName::new("v")];
    let sql = render_completeness(
        SchemaName::Staging,
        &ObjectName::new("t"),
        SchemaName::Staging,
        &ObjectName::new("t_src"),
        "2024-01-01T00:00:00Z",
        ColdIdentity::Columns(&columns),
    )
    .sql()
    .to_owned();
    assert!(
        sql.contains(r#"(s."id" IS NOT DISTINCT FROM h."id")"#),
        "{sql}"
    );
    assert!(
        sql.contains(r#"(s."v" IS NOT DISTINCT FROM h."v")"#),
        "{sql}"
    );
}

#[test]
fn create_database_quotes_org_without_safe_ident() {
    let stmt = render_create_database(&OrgId::new("Acme-1"));
    assert_eq!(stmt.sql(), r#"CREATE DATABASE IF NOT EXISTS "Acme-1""#);
}

#[test]
fn create_schema_quotes_catalog_name() {
    let stmt = render_create_schema(SchemaName::Staging);
    assert_eq!(stmt.sql(), r#"CREATE SCHEMA IF NOT EXISTS "staging""#);
    assert!(
        render_create_schema(SchemaName::Public)
            .sql()
            .contains("public")
    );
}

#[test]
fn dotted_name_qualifies_as_two_identifiers() {
    let name = ObjectName::new("public.piece");
    let stmt = render_stream_workflow_mv(&name, "SELECT 1");
    assert!(
        stmt.sql().contains(r#""public"."piece""#),
        "dotted name must split, got {}",
        stmt.sql()
    );
    assert!(
        !stmt.sql().contains("public_piece"),
        "must not mangle the dot: {}",
        stmt.sql()
    );
}

#[test]
fn renderer_prints_given_tokens() {
    let stmt = render_create_table(
        SchemaName::Public,
        &ObjectName::new("events"),
        &[col("timestamp", ColumnType::Integer)],
        None,
    );
    assert!(
        stmt.sql().contains(r#""timestamp" INTEGER"#),
        "column named timestamp typed Integer must print INTEGER, got {}",
        stmt.sql()
    );
    assert!(
        !stmt.sql().contains("TIMESTAMP"),
        "must not rewrite Integer to TIMESTAMP: {}",
        stmt.sql()
    );
}

#[test]
fn add_column_and_stream_workflow_mv_and_drop() {
    let name = ObjectName::new("orders_view");
    assert_eq!(
        render_add_column(
            SchemaName::Public,
            &name,
            &col("payload", ColumnType::Varchar)
        )
        .sql(),
        r#"ALTER TABLE "public"."orders_view" ADD COLUMN "payload" VARCHAR"#
    );
    assert_eq!(
        render_stream_workflow_mv(&name, "SELECT * FROM staging.orders").sql(),
        r#"CREATE MATERIALIZED VIEW IF NOT EXISTS "public"."orders_view" AS SELECT * FROM staging.orders"#
    );
    assert_eq!(
        render_drop(RwObjectKind::MaterializedView, SchemaName::Public, &name).sql(),
        r#"DROP MATERIALIZED VIEW IF EXISTS "public"."orders_view" CASCADE"#
    );
    assert_eq!(
        render_drop(RwObjectKind::Sink, SchemaName::Public, &name).sql(),
        r#"DROP SINK IF EXISTS "public"."orders_view""#
    );
}

#[test]
fn alter_column_set_data_type_has_no_if_not_exists() {
    let stmt = render_alter_column_type(
        SchemaName::Staging,
        &ObjectName::new("orders"),
        &col("amount", ColumnType::DoublePrecision),
    );
    assert_eq!(
        stmt.sql(),
        r#"ALTER TABLE "staging"."orders" ALTER COLUMN "amount" SET DATA TYPE DOUBLE PRECISION"#
    );
    assert!(
        !stmt.sql().contains("IF NOT EXISTS"),
        "widening ALTER must not be IF NOT EXISTS: {}",
        stmt.sql()
    );
}

#[test]
fn kafka_sink_from_public() {
    let stmt = render_kafka_sink(
        &ObjectName::new("orders_view_sink_kafka"),
        &ObjectName::new("orders_view"),
        &TopicName::new("stream.workflow.acme"),
        &[],
        &[],
        None,
        &KafkaConnect::new("broker:9092", None, None, None, Some(SecretRef::named("x"))),
        None,
    );
    assert_eq!(
        stmt.sql(),
        "CREATE SINK IF NOT EXISTS \"public\".\"orders_view_sink_kafka\"\n\
         FROM \"public\".\"orders_view\"\n\
         WITH (\n    connector = 'kafka',\n    topic = 'stream.workflow.acme',\n    properties.bootstrap.server = 'broker:9092'\n) FORMAT PLAIN ENCODE JSON"
    );
}

fn kafka() -> KafkaConnect {
    KafkaConnect::new(
        "broker:9092",
        Some("SASL_SSL".to_string()),
        Some("PLAIN".to_string()),
        Some("user".to_string()),
        Some(SecretRef::named("kafka-sasl")),
    )
}

#[test]
fn kafka_sink_redacts_password_in_display() {
    let password = Secret::new("super-secret".to_string());
    let stmt = render_kafka_sink(
        &ObjectName::new("orders_view_sink_kafka"),
        &ObjectName::new("orders_view"),
        &TopicName::new("stream.workflow.acme"),
        &["*".to_string()],
        &["id".to_string()],
        Some(KeyEncode::Text),
        &kafka(),
        Some(&password),
    );
    assert!(
        stmt.sql().contains("super-secret"),
        "wire SQL must carry the password: {}",
        stmt.sql()
    );
    let display = stmt.to_string();
    assert!(
        !display.contains("super-secret"),
        "Display must not leak the password: {display}"
    );
    assert!(
        display.contains("properties.sasl.password = '***'"),
        "Display must redact WITH secret values, got {display}"
    );
    assert_eq!(format!("{stmt:?}"), format!("Statement({display:?})"));
    assert!(stmt.sql().contains("FORMAT UPSERT ENCODE JSON"));
    assert!(stmt.sql().contains("KEY ENCODE TEXT"));
    assert!(stmt.sql().contains("connector = 'kafka'"));
    assert!(!stmt.sql().contains("scan.startup.mode"));
}

#[test]
fn source_stream_table_golden_has_no_column_list() {
    let name = ObjectName::new("fanuc_execution");
    let topic = TopicName::new("fanuc.execution");
    let stmt = render_source_stream_table(
        &name,
        &topic,
        &KafkaConnect::new("broker:9092", None, None, None, Some(SecretRef::named("x"))),
        None,
    );
    let sql = stmt.sql();
    assert_eq!(
        sql,
        "CREATE TABLE IF NOT EXISTS \"public\".\"fanuc_execution\"\n\
         INCLUDE KEY AS \"kafka_key\"\n\
         INCLUDE payload AS \"payload\"\n\
         INCLUDE timestamp AS \"arrived_time\"\n\
         WITH (\n    connector = 'kafka',\n    topic = 'fanuc.execution',\n    scan.startup.mode = 'earliest',\n    properties.bootstrap.server = 'broker:9092'\n) FORMAT PLAIN ENCODE JSON"
    );
    assert!(sql.contains("INCLUDE KEY AS \"kafka_key\""));
    assert!(sql.contains("INCLUDE payload AS \"payload\""));
    assert!(sql.contains("INCLUDE timestamp AS \"arrived_time\""));
    assert!(
        !sql.contains(" TIMESTAMPTZ") || !sql.contains("(\""),
        "must not carry a parenthesised column list: {sql}"
    );
    assert!(
        !sql.contains("staging"),
        "CREATE must not name staging: {sql}"
    );
    assert!(
        !sql.contains("stream1"),
        "CREATE must not name stream1: {sql}"
    );
    assert!(
        !sql.contains("CREATE SOURCE"),
        "CREATE SOURCE stays banned: {sql}"
    );
    assert!(sql.contains("scan.startup.mode = 'earliest'"));
    assert_eq!(stmt.to_string(), stmt.sql());
}

#[test]
fn source_stream_table_redacts_sasl_password_in_display() {
    let password = Secret::new("super-secret".to_string());
    let stmt = render_source_stream_table(
        &ObjectName::new("fanuc_execution"),
        &TopicName::new("fanuc.execution"),
        &kafka(),
        Some(&password),
    );
    assert_eq!(
        stmt.sql(),
        "CREATE TABLE IF NOT EXISTS \"public\".\"fanuc_execution\"\n\
         INCLUDE KEY AS \"kafka_key\"\n\
         INCLUDE payload AS \"payload\"\n\
         INCLUDE timestamp AS \"arrived_time\"\n\
         WITH (\n    connector = 'kafka',\n    topic = 'fanuc.execution',\n    scan.startup.mode = 'earliest',\n    properties.bootstrap.server = 'broker:9092',\n    properties.security.protocol = 'SASL_SSL',\n    properties.sasl.mechanism = 'PLAIN',\n    properties.sasl.username = 'user',\n    properties.sasl.password = 'super-secret'\n) FORMAT PLAIN ENCODE JSON"
    );
    let display = stmt.to_string();
    assert!(
        !display.contains("super-secret"),
        "Display must not leak the password: {display}"
    );
    assert!(
        display.contains("properties.sasl.password = '***'"),
        "Display must redact WITH secret values, got {display}"
    );
    assert_eq!(format!("{stmt:?}"), format!("Statement({display:?})"));
}

fn parse_field(
    name: &str,
    path: &str,
    ty: ParseType,
    required: bool,
    encrypt_key: Option<&str>,
) -> ParseField {
    ParseField::new(
        ColumnName::new(name),
        path,
        ty,
        required,
        encrypt_key.map(str::to_owned),
    )
}

fn parse_key(key: Option<&str>) -> Option<ColumnName> {
    key.map(ColumnName::new)
}

fn parse_table_sql(name: &str, key: Option<&str>, fields: &[ParseField]) -> String {
    let key = parse_key(key);
    render_parse_table(&ObjectName::new(name), key.as_ref(), fields)
        .sql()
        .to_owned()
}

fn parse_sink_sql(
    name: &str,
    into: &str,
    from: &str,
    key: Option<&str>,
    fields: &[ParseField],
) -> String {
    let key = parse_key(key);
    render_parse_sink(
        &ObjectName::new(name),
        &ObjectName::new(into),
        &ObjectName::new(from),
        key.as_ref(),
        fields,
    )
    .sql()
    .to_owned()
}

fn assert_no_parse_debris(sql: &str) {
    assert!(!sql.contains("ParseMv"), "must not name ParseMv: {sql}");
    assert!(
        !sql.contains("MATERIALIZED VIEW"),
        "parse is not an MV: {sql}"
    );
    assert!(!sql.contains("staging"), "must not name staging: {sql}");
    assert!(!sql.contains("stream1"), "must not name stream1: {sql}");
    assert!(
        !sql.contains("APPEND ONLY"),
        "parse TABLE must not be APPEND ONLY: {sql}"
    );
    assert!(
        !sql.contains("connector = 'blackhole'"),
        "internal SINK INTO, not blackhole: {sql}"
    );
    assert!(!sql.contains("TRY_CAST"), "must not emit TRY_CAST: {sql}");
    assert!(
        !sql.contains("CASE "),
        "must not emit CASE in SELECT: {sql}"
    );
}

#[test]
fn parse_table_golden_pk_record_id() {
    let fields = [
        parse_field("s", "s", ParseType::Str, true, None),
        parse_field("i", "i", ParseType::Int, true, None),
        parse_field("f", "f", ParseType::Float, true, None),
        parse_field("b", "b", ParseType::Bool, true, None),
        parse_field("j", "j", ParseType::Json, true, None),
        parse_field("ms", "ms", ParseType::UnixMs, true, None),
        parse_field("sec", "sec", ParseType::UnixS, true, None),
        parse_field("tz", "tz", ParseType::TimestampTz, true, None),
    ];
    let sql = parse_table_sql("execution", None, &fields);
    assert_eq!(
        sql,
        "CREATE TABLE IF NOT EXISTS \"public\".\"execution\" (\
         \"s\" VARCHAR, \"i\" BIGINT, \"f\" DOUBLE PRECISION, \"b\" BOOLEAN, \
         \"j\" JSONB, \"ms\" TIMESTAMPTZ, \"sec\" TIMESTAMPTZ, \"tz\" TIMESTAMPTZ, \
         \"_record_id\" VARCHAR, PRIMARY KEY (\"_record_id\"))"
    );
    assert_no_parse_debris(&sql);
}

#[test]
fn parse_table_key_varchar_before_record_id() {
    let sql = parse_table_sql(
        "execution",
        Some("machine_id"),
        &[parse_field("mode", "mode", ParseType::Str, true, None)],
    );
    assert_eq!(
        sql,
        "CREATE TABLE IF NOT EXISTS \"public\".\"execution\" (\
         \"mode\" VARCHAR, \"machine_id\" VARCHAR, \
         \"_record_id\" VARCHAR, PRIMARY KEY (\"_record_id\"))"
    );
}

#[test]
fn parse_sink_golden_per_parse_type() {
    let fields = [
        parse_field("s", "s", ParseType::Str, true, None),
        parse_field("i", "i", ParseType::Int, true, None),
        parse_field("f", "f", ParseType::Float, true, None),
        parse_field("b", "b", ParseType::Bool, true, None),
        parse_field("j", "j", ParseType::Json, true, None),
        parse_field("ms", "ms", ParseType::UnixMs, true, None),
        parse_field("sec", "sec", ParseType::UnixS, true, None),
        parse_field("tz", "tz", ParseType::TimestampTz, true, None),
    ];
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "fanuc_execution",
        None,
        &fields,
    );
    assert!(
        sql.starts_with(
            "CREATE SINK IF NOT EXISTS \"public\".\"execution__sink_into\" INTO \"public\".\"execution\" AS SELECT "
        ),
        "SINK INTO missing: {sql}"
    );
    assert!(
        sql.contains(r#""payload" ->> 's' AS "s""#),
        "Str projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"("payload" -> 'i')::BIGINT AS "i""#),
        "Int projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"("payload" -> 'f')::DOUBLE PRECISION AS "f""#),
        "Float projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"("payload" -> 'b')::BOOLEAN AS "b""#),
        "Bool projection missing: {sql}"
    );
    assert!(
        sql.contains(r#""payload" -> 'j' AS "j""#),
        "Json projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"to_timestamp(("payload" ->> 'ms')::DOUBLE PRECISION / 1000.0) AS "ms""#),
        "UnixMs projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"to_timestamp(("payload" ->> 'sec')::DOUBLE PRECISION) AS "sec""#),
        "UnixS projection missing: {sql}"
    );
    assert!(
        sql.contains(r#"("payload" ->> 'tz')::TIMESTAMPTZ AS "tz""#),
        "TimestampTz projection missing: {sql}"
    );
    assert!(
        sql.contains("WITH (type = 'append-only', force_append_only = 'true')"),
        "force_append_only missing: {sql}"
    );
    assert_no_parse_debris(&sql);
    let record_id_at = sql.find(r#"AS "_record_id""#).expect("_record_id alias");
    let from_at = sql.find(" FROM ").expect("FROM");
    assert!(
        record_id_at < from_at,
        "_record_id must be last select item: {sql}"
    );
    assert!(
        !sql[record_id_at + 1..from_at].contains(" AS "),
        "nothing after _record_id in SELECT: {sql}"
    );
}

#[test]
fn parse_sink_required_exists_and_typeof_allow_null() {
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "fanuc_execution",
        None,
        &[parse_field("mode", "mode", ParseType::Str, true, None)],
    );
    assert_eq!(
        sql,
        "CREATE SINK IF NOT EXISTS \"public\".\"execution__sink_into\" INTO \"public\".\"execution\" AS SELECT \
         \"payload\" ->> 'mode' AS \"mode\", \
         md5('fanuc_execution' || ':' || \"payload\"::VARCHAR) AS \"_record_id\" \
         FROM \"public\".\"fanuc_execution\" \
         WHERE jsonb_exists(\"payload\", 'mode') AND jsonb_typeof(\"payload\" -> 'mode') IN ('string','null') \
         WITH (type = 'append-only', force_append_only = 'true')"
    );
}

#[test]
fn parse_sink_optional_wrong_type_where() {
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "fanuc_execution",
        None,
        &[parse_field("n", "n", ParseType::Int, false, None)],
    );
    assert!(
        sql.contains(
            "(NOT jsonb_exists(\"payload\", 'n') OR jsonb_typeof(\"payload\" -> 'n') IN ('number','null'))"
        ),
        "optional Int must skip-or-typeof, got {sql}"
    );
    assert!(
        !sql.contains("jsonb_exists(\"payload\", 'n') AND"),
        "optional field must not require exists: {sql}"
    );
}

#[test]
fn parse_sink_record_id_last_strips_encrypt_paths() {
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "fanuc_execution",
        None,
        &[
            parse_field("mode", "mode", ParseType::Str, true, None),
            parse_field("note", "secret_note", ParseType::Str, false, Some("dek")),
        ],
    );
    assert!(
        sql.contains(
            r#"md5('fanuc_execution' || ':' || ("payload" - 'secret_note')::VARCHAR) AS "_record_id""#
        ),
        "encrypt_key path must be subtracted, got {sql}"
    );
    let record_id_at = sql.find(r#"AS "_record_id""#).expect("_record_id");
    let from_at = sql.find(" FROM ").expect("FROM");
    assert!(record_id_at < from_at, "_record_id last: {sql}");
}

#[test]
fn parse_sink_key_convert_from() {
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "fanuc_execution",
        Some("machine_id"),
        &[parse_field("mode", "mode", ParseType::Str, true, None)],
    );
    assert!(
        sql.contains(r#"convert_from("kafka_key", 'UTF8') AS "machine_id""#),
        "key projection missing: {sql}"
    );
    let key_at = sql.find("convert_from").expect("convert_from");
    let record_id_at = sql.find(r#"AS "_record_id""#).expect("_record_id");
    assert!(key_at < record_id_at, "key before _record_id: {sql}");
}

#[test]
fn parse_sink_quotes_label_and_path() {
    let sql = parse_sink_sql(
        "execution__sink_into",
        "execution",
        "o'reilly",
        None,
        &[parse_field(
            r#"weird"name"#,
            "it's",
            ParseType::Str,
            true,
            None,
        )],
    );
    assert!(
        sql.contains(r#"'it''s'"#),
        "path quote must be a doubled SQL literal, got {sql}"
    );
    assert!(
        sql.contains(r#"md5('o''reilly' || ':' ||"#),
        "from label quote must be a doubled SQL literal, got {sql}"
    );
    assert!(
        sql.contains(r#"AS "weird""name""#),
        "column name quote must be doubled ident, got {sql}"
    );
    assert!(
        !sql.contains("md5('o'reilly'"),
        "must not concatenate an unescaped quote into the label literal: {sql}"
    );
}

#[test]
fn drop_legacy_stream1_and_exists_probe() {
    let name = ObjectName::new("orders");
    assert_eq!(
        render_drop_legacy_stream1(RwObjectKind::MaterializedView, &name).sql(),
        r#"DROP MATERIALIZED VIEW IF EXISTS "stream1"."orders" CASCADE"#
    );
    assert_eq!(
        render_drop_legacy_stream1(RwObjectKind::Sink, &name).sql(),
        r#"DROP SINK IF EXISTS "stream1"."orders""#
    );
    assert_eq!(
        render_object_exists_legacy_stream1(RwObjectKind::MaterializedView, &name).sql(),
        "SELECT 1 FROM rw_catalog.rw_materialized_views mv JOIN rw_catalog.rw_schemas s ON mv.schema_id = s.id \
         WHERE mv.name = 'orders' AND s.name = 'stream1'"
    );
    assert!(
        !render_drop_legacy_stream1(RwObjectKind::Sink, &name)
            .sql()
            .contains("CASCADE"),
        "legacy DROP SINK must not CASCADE"
    );
}

#[test]
fn kafka_sink_plain_when_no_upsert() {
    let stmt = render_kafka_sink(
        &ObjectName::new("s"),
        &ObjectName::new("mv"),
        &TopicName::new("t"),
        &[],
        &[],
        None,
        &KafkaConnect::new("broker:9092", None, None, None, Some(SecretRef::named("x"))),
        None,
    );
    assert!(stmt.sql().contains("FORMAT PLAIN ENCODE JSON"));
    assert!(stmt.sql().contains("\nFROM "));
    assert!(!stmt.sql().contains("primary_key"));
    assert!(!stmt.sql().contains("properties.sasl.password"));
}

#[test]
fn object_exists_and_columns_of_probes() {
    let name = ObjectName::new("orders");
    assert_eq!(
        render_object_exists(RwObjectKind::Table, SchemaName::Staging, &name).sql(),
        "SELECT 1 FROM rw_catalog.rw_tables t JOIN rw_catalog.rw_schemas s ON t.schema_id = s.id \
         WHERE t.name = 'orders' AND s.name = 'staging'"
    );
    let dotted = ObjectName::new("public.piece");
    let exists = render_object_exists(RwObjectKind::MaterializedView, SchemaName::Staging, &dotted);
    let sql = exists.sql();
    assert!(sql.contains("mv.name = 'piece'"));
    assert!(sql.contains("s.name = 'public'"));
    assert!(!sql.contains("public_piece"));

    assert_eq!(
        render_columns_of(SchemaName::Public, &ObjectName::new("orders_view")).sql(),
        "SELECT column_name, data_type, character_maximum_length FROM information_schema.columns \
         WHERE table_schema = 'public' AND table_name = 'orders_view' ORDER BY ordinal_position"
    );
    assert_eq!(
        render_row_exists(
            SchemaName::Staging,
            &ObjectName::new("hop_kfk"),
            &ColumnName::new("_record_id"),
            "k-0",
        )
        .sql(),
        r#"SELECT 1 FROM "staging"."hop_kfk" WHERE "_record_id" = 'k-0' LIMIT 1"#
    );
}

#[test]
fn iceberg_compaction_schedule_and_compactor_count_goldens() {
    assert_eq!(
        render_iceberg_compaction_schedule(&ObjectName::new("orders_iceberg_sink")).sql(),
        "SELECT schedule_state, pending_snapshot_count, next_compaction_after_sec, is_triggerable \
         FROM rw_catalog.rw_iceberg_compaction_schedules WHERE sink_name = 'orders_iceberg_sink'"
    );
    assert_eq!(
        render_iceberg_compaction_schedule(&ObjectName::new("o'reilly")).sql(),
        "SELECT schedule_state, pending_snapshot_count, next_compaction_after_sec, is_triggerable \
         FROM rw_catalog.rw_iceberg_compaction_schedules WHERE sink_name = 'o''reilly'"
    );
    assert_eq!(
        render_iceberg_compactor_count().sql(),
        "SELECT count(*) FROM rw_catalog.rw_worker_nodes WHERE is_iceberg_compactor = TRUE"
    );
}

#[test]
fn view_and_source_drop_and_exists_goldens() {
    let name = ObjectName::new("orders");
    assert_eq!(
        render_drop(RwObjectKind::View, SchemaName::Staging, &name).sql(),
        r#"DROP VIEW IF EXISTS "staging"."orders""#
    );
    assert_eq!(
        render_drop(RwObjectKind::Source, SchemaName::Staging, &name).sql(),
        r#"DROP SOURCE IF EXISTS "staging"."orders""#
    );
    assert_eq!(
        render_object_exists(RwObjectKind::View, SchemaName::Staging, &name).sql(),
        "SELECT 1 FROM rw_catalog.rw_views v JOIN rw_catalog.rw_schemas s ON v.schema_id = s.id \
         WHERE v.name = 'orders' AND s.name = 'staging'"
    );
    assert_eq!(
        render_object_exists(RwObjectKind::Source, SchemaName::Staging, &name).sql(),
        "SELECT 1 FROM rw_catalog.rw_sources src JOIN rw_catalog.rw_schemas s ON src.schema_id = s.id \
         WHERE src.name = 'orders' AND s.name = 'staging'"
    );
}

#[test]
fn drop_cascade_only_on_table_and_materialized_view() {
    let name = ObjectName::new("orders");
    assert!(
        render_drop(RwObjectKind::Table, SchemaName::Staging, &name)
            .sql()
            .contains("CASCADE"),
        "DROP TABLE must CASCADE"
    );
    assert!(
        render_drop(RwObjectKind::MaterializedView, SchemaName::Public, &name,)
            .sql()
            .contains("CASCADE"),
        "DROP MATERIALIZED VIEW must CASCADE"
    );
    assert!(
        !render_drop(RwObjectKind::View, SchemaName::Staging, &name)
            .sql()
            .contains("CASCADE"),
        "DROP VIEW must not CASCADE"
    );
    assert!(
        !render_drop(RwObjectKind::Source, SchemaName::Staging, &name)
            .sql()
            .contains("CASCADE"),
        "DROP SOURCE must not CASCADE"
    );
    assert!(
        !render_drop(RwObjectKind::Sink, SchemaName::Public, &name)
            .sql()
            .contains("CASCADE"),
        "DROP SINK must not CASCADE"
    );
}

#[test]
fn relation_columns_renders_kind_qualified_join() {
    let name = ObjectName::new("orders");
    let cases = [
        (RwObjectKind::Table, "table"),
        (RwObjectKind::MaterializedView, "materialized view"),
        (RwObjectKind::Sink, "sink"),
        (RwObjectKind::View, "view"),
        (RwObjectKind::Source, "source"),
    ];
    for (kind, relation_type) in cases {
        let expected = format!(
            "SELECT c.name, c.data_type, c.is_primary_key \
             FROM rw_catalog.rw_columns c \
             JOIN rw_catalog.rw_relations r ON c.relation_id = r.id \
             JOIN rw_catalog.rw_schemas s ON r.schema_id = s.id \
             WHERE r.name = 'orders' AND s.name = 'staging' \
             AND r.relation_type = '{relation_type}' AND c.is_hidden = false \
             ORDER BY c.position"
        );
        assert_eq!(
            render_relation_columns(kind, SchemaName::Staging, &name).sql(),
            expected,
            "{kind:?}"
        );
    }
}

#[test]
fn digit_leading_object_gets_t_prefix() {
    let stmt = render_stream_workflow_mv(&ObjectName::new("1orders"), "SELECT 1");
    assert!(stmt.sql().contains(r#""t_1orders""#), "got {}", stmt.sql());
}

#[test]
fn is_plain_identifier_rejects_mangled_or_uppercase() {
    assert!(is_plain_identifier("orders"));
    assert!(is_plain_identifier("_id"));
    assert!(is_plain_identifier("a1"));
    assert!(!is_plain_identifier(""));
    assert!(!is_plain_identifier("1orders"));
    assert!(!is_plain_identifier("Orders"));
    assert!(!is_plain_identifier("public.piece"));
    assert!(!is_plain_identifier("a-b"));
}

#[test]
fn create_table_composite_primary_key_preserves_caller_order() {
    let stmt = render_create_table(
        SchemaName::Staging,
        &ObjectName::new("cycle"),
        &[
            col("b", ColumnType::Varchar),
            col("a", ColumnType::Varchar),
            col("val", ColumnType::Varchar),
        ],
        Some(&[ColumnName::new("a"), ColumnName::new("b")]),
    );
    assert_eq!(
        stmt.sql(),
        r#"CREATE TABLE IF NOT EXISTS "staging"."cycle" ("b" VARCHAR, "a" VARCHAR, "val" VARCHAR, PRIMARY KEY ("a", "b"))"#
    );
}

#[test]
fn insert_emits_no_on_conflict_for_any_key() {
    let keyed = render_create_table(
        SchemaName::Staging,
        &ObjectName::new("cycle"),
        &[
            col("a", ColumnType::Varchar),
            col("b", ColumnType::Varchar),
            col("val", ColumnType::Varchar),
        ],
        Some(&[ColumnName::new("a"), ColumnName::new("b")]),
    );
    assert!(
        keyed.sql().contains(r#"PRIMARY KEY ("a", "b")"#),
        "got {}",
        keyed.sql()
    );

    let stmt = render_insert(
        SchemaName::Staging,
        &ObjectName::new("cycle"),
        &[
            ColumnName::new("a"),
            ColumnName::new("b"),
            ColumnName::new("val"),
        ],
        &[vec![
            Value::Text("1".into()),
            Value::Text("2".into()),
            Value::Text("x".into()),
        ]],
    );
    let sql = stmt.sql();
    assert_eq!(
        sql,
        r#"INSERT INTO "staging"."cycle" ("a", "b", "val") VALUES ('1', '2', 'x')"#
    );
    assert!(
        !sql.contains("ON CONFLICT"),
        "RisingWave INSERT has no ON CONFLICT clause: {sql}"
    );
    assert!(!sql.contains("DO UPDATE"), "{sql}");
    assert!(!sql.contains("DO NOTHING"), "{sql}");
}

#[test]
fn insert_multi_row_literals_and_redacts_display() {
    let stmt = render_insert(
        SchemaName::Staging,
        &ObjectName::new("orders"),
        &[ColumnName::new("id"), ColumnName::new("name")],
        &[
            vec![Value::BigInt(1), Value::Text("alice".into())],
            vec![Value::BigInt(2), Value::Text("bob".into())],
        ],
    );
    assert_eq!(
        stmt.sql(),
        r#"INSERT INTO "staging"."orders" ("id", "name") VALUES (1, 'alice'), (2, 'bob')"#
    );
    let display = stmt.to_string();
    assert!(
        !display.contains("alice") && !display.contains("bob") && !display.contains("(1,"),
        "Display must not show row values: {display}"
    );
    assert!(
        display.contains(r#"INSERT INTO "staging"."orders" ("id", "name") VALUES [2 rows]"#),
        "Display must show shape, got {display}"
    );
    assert_eq!(MAX_ROWS_PER_INSERT, 1024);
}

#[test]
fn insert_timestamptz_renders_rfc3339_and_redacts_display() {
    let stmt = render_insert(
        SchemaName::Staging,
        &ObjectName::new("events"),
        &[ColumnName::new("ts")],
        &[vec![Value::Timestamptz(1_700_000_000_000)]],
    );
    assert_eq!(
        stmt.sql(),
        r#"INSERT INTO "staging"."events" ("ts") VALUES ('2023-11-14T22:13:20+00:00')"#
    );
    let display = stmt.to_string();
    assert!(
        !display.contains("2023-11-14"),
        "Display must not show the timestamp: {display}"
    );
    assert!(display.contains("[1 rows]"), "{display}");
}

#[test]
fn insert_timestamptz_millis_keep_fraction() {
    let stmt = render_insert(
        SchemaName::Staging,
        &ObjectName::new("events"),
        &[ColumnName::new("ts")],
        &[vec![Value::Timestamptz(1_700_000_000_123)]],
    );
    assert!(
        stmt.sql().contains("'2023-11-14T22:13:20.123+00:00'"),
        "got {}",
        stmt.sql()
    );
}

#[test]
fn insert_timestamp_micros_keeps_every_digit_and_the_millisecond_variant_is_unchanged() {
    let stmt = render_insert(
        SchemaName::Staging,
        &ObjectName::new("events"),
        &[ColumnName::new("ts")],
        &[
            vec![Value::TimestampMicros(1_700_000_000_000_001)],
            vec![Value::TimestampMicros(-1)],
            vec![Value::Timestamptz(1_700_000_000_123)],
        ],
    );
    let sql = stmt.sql();
    assert!(
        sql.contains("'2023-11-14T22:13:20.000001+00:00'"),
        "got {sql}"
    );
    assert!(
        sql.contains("'1969-12-31T23:59:59.999999+00:00'"),
        "got {sql}"
    );
    assert!(sql.contains("'2023-11-14T22:13:20.123+00:00'"), "got {sql}");
}

#[test]
fn insert_quotes_text_and_flush_is_flush() {
    let stmt = render_insert(
        SchemaName::Public,
        &ObjectName::new("t"),
        &[ColumnName::new("note")],
        &[vec![Value::Text("O'Brien".into())]],
    );
    assert!(stmt.sql().contains("'O''Brien'"), "got {}", stmt.sql());
    assert_eq!(render_flush().sql(), "FLUSH");
    assert_eq!(render_flush().to_string(), "FLUSH");
}

#[test]
fn rename_table_golden_bare_quoted_target() {
    let stmt = render_rename_table(
        SchemaName::Staging,
        &ObjectName::new("t"),
        &ObjectName::new("t_old"),
    );
    assert_eq!(stmt.sql(), r#"ALTER TABLE "staging"."t" RENAME TO "t_old""#);
    let dotted_to = render_rename_table(
        SchemaName::Staging,
        &ObjectName::new("t_next"),
        &ObjectName::new("staging.t"),
    );
    assert_eq!(
        dotted_to.sql(),
        r#"ALTER TABLE "staging"."t_next" RENAME TO "t""#
    );
    assert!(
        !dotted_to.sql().contains(r#"RENAME TO "staging"."t""#),
        "RisingWave rejects a qualified rename target: {}",
        dotted_to.sql()
    );
}

#[test]
fn rename_table_object_name_goes_through_safe_ident() {
    let stmt = render_rename_table(
        SchemaName::Staging,
        &ObjectName::new("t"),
        &ObjectName::new(r#"weird"name"#),
    );
    assert_eq!(
        stmt.sql(),
        r#"ALTER TABLE "staging"."t" RENAME TO "weird_name""#
    );
}

#[test]
fn insert_select_golden_explicit_columns_and_predicate() {
    let stmt = render_insert_select(
        SchemaName::Staging,
        &ObjectName::new("t_next"),
        &ObjectName::new("t"),
        &[
            ColumnName::new("id"),
            ColumnName::new("ts"),
            ColumnName::new(r#"weird"name"#),
        ],
        "\"ts\" >= TIMESTAMP '2026-01-01 00:00:00'",
    );
    assert_eq!(
        stmt.sql(),
        "INSERT INTO \"staging\".\"t_next\" (\"id\", \"ts\", \"weird\"\"name\") \
         SELECT \"id\", \"ts\", \"weird\"\"name\" FROM \"staging\".\"t\" \
         WHERE \"ts\" >= TIMESTAMP '2026-01-01 00:00:00'"
    );
    assert!(!stmt.sql().contains('*'));
}

#[test]
fn insert_select_empty_columns_is_caller_contract_never_star() {
    let stmt = render_insert_select(
        SchemaName::Staging,
        &ObjectName::new("t_next"),
        &ObjectName::new("t"),
        &[],
        "\"ts\" >= TIMESTAMP '2026-01-01 00:00:00'",
    );
    assert_eq!(
        stmt.sql(),
        "INSERT INTO \"staging\".\"t_next\" () SELECT  FROM \"staging\".\"t\" \
         WHERE \"ts\" >= TIMESTAMP '2026-01-01 00:00:00'"
    );
    assert!(!stmt.sql().contains('*'));
}

#[test]
fn rfc3339_epoch_is_unix_zero() {
    assert_eq!(rfc3339_utc_millis(0), "1970-01-01T00:00:00+00:00");
    assert_eq!(rfc3339_utc_millis(-1000), "1969-12-31T23:59:59+00:00");
}

#[test]
fn quote_ident_doubles_embedded_quotes() {
    let col = Column::new(ColumnName::new(r#"weird"name"#), ColumnType::Integer);
    let sql = render_add_column(SchemaName::Public, &ObjectName::new("events"), &col)
        .sql()
        .to_string();
    assert!(
        sql.contains(r#""weird""name""#),
        "embedded quotes must be doubled, got {sql}"
    );
}

fn iceberg() -> IcebergConnect {
    IcebergConnect::new(
        "stair-engine-warehouse",
        "lakekeeper",
        "http://lakekeeper:8181/catalog",
    )
}

fn append_sink_render(write: &WriteMode) -> IcebergSinkRender<'_> {
    IcebergSinkRender {
        write,
        commit_checkpoint_interval: 60,
        compaction_interval_secs: 14_400,
        delete_files_threshold: None,
        target_file_size_mb: 256,
        snapshot_max_age_ms: 3_600_000,
        snapshot_retain_last: 3,
    }
}

fn upsert_sink_render(write: &WriteMode) -> IcebergSinkRender<'_> {
    IcebergSinkRender {
        write,
        commit_checkpoint_interval: 60,
        compaction_interval_secs: 14_400,
        delete_files_threshold: Some(32),
        target_file_size_mb: 256,
        snapshot_max_age_ms: 3_600_000,
        snapshot_retain_last: 3,
    }
}

const ICEBERG_APPEND_SINK: &str = "\
CREATE SINK IF NOT EXISTS \"staging\".\"t_iceberg_sink\"
FROM \"staging\".\"t\"
WITH (
    connector = 'iceberg',
    warehouse.path = 'stair-engine-warehouse',
    database.name = 'acme',
    table.name = 't',
    catalog.type = 'rest_rust',
    catalog.name = 'lakekeeper',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    type = 'append-only',
    force_append_only = 'true',
    is_exactly_once = 'true',
    commit_checkpoint_interval = '60',
    enable_compaction = 'true',
    compaction_interval_sec = '14400',
    compaction.type = 'full',
    compaction.target_file_size_mb = '256',
    enable_snapshot_expiration = 'true',
    snapshot_expiration_max_age_millis = '3600000',
    snapshot_expiration_retain_last = '3'
)";

const ICEBERG_UPSERT_SINK: &str = "\
CREATE SINK IF NOT EXISTS \"staging\".\"t_iceberg_sink\"
FROM \"staging\".\"t\"
WITH (
    connector = 'iceberg',
    warehouse.path = 'stair-engine-warehouse',
    database.name = 'acme',
    table.name = 't',
    catalog.type = 'rest_rust',
    catalog.name = 'lakekeeper',
    catalog.uri = 'http://lakekeeper:8181/catalog',
    type = 'upsert',
    primary_key = 'a,b',
    is_exactly_once = 'true',
    commit_checkpoint_interval = '60',
    enable_compaction = 'true',
    compaction_interval_sec = '14400',
    compaction.type = 'full',
    compaction.target_file_size_mb = '256',
    compaction.delete_files_count_threshold = '32',
    enable_snapshot_expiration = 'true',
    snapshot_expiration_max_age_millis = '3600000',
    snapshot_expiration_retain_last = '3'
)";

const ICEBERG_SOURCE: &str = "\
CREATE SOURCE IF NOT EXISTS \"staging\".\"t_iceberg_src\"
WITH (
    connector = 'iceberg',
    warehouse.path = 'stair-engine-warehouse',
    database.name = 'acme',
    table.name = 't',
    catalog.type = 'rest_rust',
    catalog.name = 'lakekeeper',
    catalog.uri = 'http://lakekeeper:8181/catalog'
)";

fn render_sample_append() -> Statement {
    render_iceberg_sink(
        SchemaName::Staging,
        &ObjectName::new("t_iceberg_sink"),
        &ObjectName::new("t"),
        "acme",
        "t",
        &iceberg(),
        &append_sink_render(&WriteMode::AppendOnly),
    )
}

fn render_sample_upsert() -> Statement {
    let write = WriteMode::derive(&[ColumnName::new("a"), ColumnName::new("b")]);
    render_iceberg_sink(
        SchemaName::Staging,
        &ObjectName::new("t_iceberg_sink"),
        &ObjectName::new("t"),
        "acme",
        "t",
        &iceberg(),
        &upsert_sink_render(&write),
    )
}

fn render_sample_source() -> Statement {
    render_iceberg_source(
        SchemaName::Staging,
        &ObjectName::new("t_iceberg_src"),
        "acme",
        "t",
        &iceberg(),
    )
}

fn assert_no_credential_looking(label: &str, text: &str) {
    let lower = text.to_ascii_lowercase();
    for needle in [
        "s3.access",
        "s3.secret",
        "access-key",
        "secret-key",
        "secretref",
        "sasl.password",
        "token =",
        "credential =",
    ] {
        assert!(
            !lower.contains(needle),
            "{label} contains credential-looking {needle:?}: {text}"
        );
    }
}

#[test]
fn iceberg_append_sink_golden() {
    let stmt = render_sample_append();
    assert_eq!(stmt.sql(), ICEBERG_APPEND_SINK);
    assert!(!stmt.sql().contains("primary_key"));
    assert!(!stmt.sql().contains("create_table_if_not_exists"));
    assert!(!stmt.sql().contains("write_mode"));
    assert!(!stmt.sql().contains("format_version"));
    assert!(!stmt.sql().contains("auto.schema.change"));
}

#[test]
fn iceberg_upsert_sink_golden() {
    let stmt = render_sample_upsert();
    assert_eq!(stmt.sql(), ICEBERG_UPSERT_SINK);
    assert!(!stmt.sql().contains("force_append_only"));
    assert!(!stmt.sql().contains("create_table_if_not_exists"));
}

#[test]
fn iceberg_source_golden() {
    let stmt = render_sample_source();
    assert_eq!(stmt.sql(), ICEBERG_SOURCE);
    assert!(!stmt.sql().contains("s3."));
    assert!(stmt.sql().contains("catalog.type = 'rest_rust'"));
    assert!(!stmt.sql().contains("vended_credentials"));
}

#[test]
fn iceberg_catalog_uri_has_no_trailing_slash() {
    let stmt = render_sample_source();
    assert!(
        stmt.sql()
            .contains("catalog.uri = 'http://lakekeeper:8181/catalog'"),
        "normalised uri must render without a trailing slash: {}",
        stmt.sql()
    );
    assert!(
        !stmt.sql().contains("catalog/'"),
        "rendered uri must not grow a trailing slash: {}",
        stmt.sql()
    );
}

#[test]
fn iceberg_ddl_redacts_credentials() {
    let connect = iceberg();
    assert_no_credential_looking("IcebergConnect Debug", &format!("{connect:?}"));
    assert_no_credential_looking("IcebergConnect Display", &connect.to_string());
    for (label, stmt) in [
        ("append sink", render_sample_append()),
        ("upsert sink", render_sample_upsert()),
        ("source", render_sample_source()),
    ] {
        assert_no_credential_looking(&format!("{label} sql"), stmt.sql());
        assert_no_credential_looking(&format!("{label} Display"), &stmt.to_string());
        assert_no_credential_looking(&format!("{label} Debug"), &format!("{stmt:?}"));
    }
}

#[test]
fn inference_identifiers_never_appear_in_this_crate() {
    const FILES: &[&str] = &[
        include_str!("../lib.rs"),
        include_str!("../ids.rs"),
        include_str!("../retry.rs"),
        include_str!("../secret.rs"),
        include_str!("../task.rs"),
        include_str!("../types.rs"),
        include_str!("mod.rs"),
        include_str!("ids.rs"),
        include_str!("spec.rs"),
        include_str!("render.rs"),
        include_str!("error.rs"),
        include_str!("exec.rs"),
        include_str!("session.rs"),
        include_str!("write.rs"),
        include_str!("../write.rs"),
    ];
    let needles = [
        concat!("map", "_type"),
        concat!("BIGINT", "_COLUMN_NAMES"),
        concat!("INTEGER", "_MAX"),
        concat!("infer", "_columns"),
    ];
    for needle in needles {
        for src in FILES {
            assert!(
                !src.contains(needle),
                "{needle} must never appear in stair-bridge"
            );
        }
    }
}
