// SPDX-License-Identifier: Apache-2.0
use super::*;
use serde_json::json;
use std::collections::BTreeSet;

const DEMO_JSON: &str = r#"{
    "sources": {"cnc": {"type": "kafka", "streams": [
        {"name": "execution"}, {"name": "piece"}, {"name": "secret_note"}
    ]}},
    "tables": {"piece_done": {"kind": "lake", "write": "append_only", "columns": [
        {"name": "machine_id", "type": "text", "nullable": false}
    ]}},
    "stream": {"workflows": [{"name": "parse_cnc", "tables": [
        {"name": "execution", "operation": "parse", "from": "cnc_execution",
         "parse_model": {"fields": [{"name": "machine_id", "path": "machine_id", "ty": "Str"}]}},
        {"name": "piece", "operation": "parse", "from": "cnc_piece",
         "parse_model": {"fields": [{"name": "machine_id", "path": "machine_id", "ty": "Str"}]}}
    ]}]}
}"#;
const SAMPLE_JSON: &str = include_str!("../tests/fixtures/sample_workflow.json");

fn authored_demo() -> OrgDocument {
    OrgDocument::from_authored(DEMO_JSON).expect("demo")
}

fn err_display(json: &str) -> String {
    OrgDocument::from_authored(json)
        .expect_err("refuse")
        .to_string()
}

fn wrap_sources(body: &str) -> String {
    format!(r#"{{"sources": {body}}}"#)
}

#[test]
fn from_authored_demo_shape() {
    let doc = authored_demo();
    assert_eq!(doc.sources.len(), 1);
    let cnc = doc.sources.get("cnc").expect("cnc");
    assert_eq!(cnc.kind, SourceType::Kafka);
    let expected = [
        ("execution", "cnc_execution"),
        ("piece", "cnc_piece"),
        ("secret_note", "cnc_secret_note"),
    ];
    assert_eq!(cnc.streams.len(), expected.len());
    for (stream, (name, label)) in cnc.streams.iter().zip(expected) {
        assert_eq!(stream.name, name);
        assert_eq!(stream.label(), label);
    }

    let stream = doc.stream.as_ref().expect("stream");
    assert_eq!(stream.workflows.len(), 1);
    assert_eq!(stream.workflows[0].name, "parse_cnc");
    assert_eq!(stream.workflows[0].tables.len(), 2);
    for table in &stream.workflows[0].tables {
        assert!(matches!(table, StreamTable::Parse(_)));
    }
}

#[test]
fn explicit_label_overrides_default() {
    let json = wrap_sources(
        r#"{
            "cnc": {
                "type": "kafka",
                "streams": [{ "name": "state", "label": "cnc_state" }]
            }
        }"#,
    );
    let doc = OrgDocument::from_authored(&json).expect("decode");
    let stream = &doc.sources["cnc"].streams[0];
    assert_eq!(stream.label(), "cnc_state");
}

#[test]
fn source_stream_lookup() {
    let doc = authored_demo();
    let found = doc.source_stream("cnc_secret_note").expect("label");
    assert_eq!(found.source, "cnc");
    assert_eq!(found.name, "secret_note");
    assert_eq!(found.label, "cnc_secret_note");
    assert!(doc.source_stream("missing").is_none());
}

#[test]
fn retired_events() {
    let msg = err_display(
        r#"{"events": {}, "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}}}"#,
    );
    assert!(msg.contains("events"), "{msg}");
    assert!(msg.contains("P2.11"), "{msg}");
}

#[test]
fn retired_message_models() {
    let msg = err_display(
        r#"{"message_models": {}, "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}}}"#,
    );
    assert!(msg.contains("message_models"), "{msg}");
    assert!(msg.contains("P2.11"), "{msg}");
}

#[test]
fn retired_source_topic() {
    let msg = err_display(
        r#"{"source_topic": "x", "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}}}"#,
    );
    assert!(msg.contains("source_topic"), "{msg}");
    assert!(msg.contains("P2.11"), "{msg}");
}

#[test]
fn retired_stream_triggers() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "stream": {"workflows": [{"name": "w", "triggers": ["x"], "tables": [{
            "name": "t", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}
        }]}]}
    }"#;
    let msg = err_display(json);
    assert!(msg.contains("stream.workflows[].triggers"), "{msg}");
}

#[test]
fn events_wins_over_unknown_sinks() {
    let msg = err_display(r#"{"events": {}, "sinks": {}}"#);
    assert!(msg.contains("events"), "{msg}");
    assert!(!msg.contains("sinks"), "{msg}");
    assert!(!msg.contains("unknown field"), "{msg}");
}

#[test]
fn retired_lakehouse_non_empty_is_refused() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}]}}"#);
    let with_rows = json.replacen(
        "{\"sources\"",
        "{\"lakehouse\": [{\"table\": \"orders\"}], \"sources\"",
        1,
    );
    let err = OrgDocument::from_authored(&with_rows).expect_err("lakehouse");
    match err {
        OrgError::RetiredKey { key, .. } => assert_eq!(key, "lakehouse"),
        other => panic!("expected RetiredKey lakehouse, got {other}"),
    }
}

#[test]
fn absent_or_empty_lakehouse_is_accepted() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}]}}"#);
    OrgDocument::from_authored(&json).expect("absent");
    let with_empty = json.replacen("{\"sources\"", "{\"lakehouse\": [], \"sources\"", 1);
    OrgDocument::from_authored(&with_empty).expect("empty array");
}

#[test]
fn malformed_lakehouse_value_still_fails_decode() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}]}}"#);
    let malformed = json.replacen("{\"sources\"", "{\"lakehouse\": 5, \"sources\"", 1);
    assert!(OrgDocument::from_authored(&malformed).is_err());
}

#[test]
fn stream_table_time_column_is_retired_even_when_null_or_empty() {
    for value in ["null", "\"\"", "\"ts\""] {
        let json = format!(
            r#"{{"sources": {{"s": {{"type": "kafka", "streams": [{{"name": "a"}}]}}}},
                "stream": {{"workflows": [{{"name": "w", "tables": [{{"name": "t", "query": "SELECT 1", "upsert_constraints": [], "time_column": {value}}}]}}]}}}}"#
        );
        let err = OrgDocument::from_authored(&json).expect_err("time_column");
        match err {
            OrgError::RetiredKey { key, .. } => assert_eq!(key, "time_column", "value {value}"),
            other => panic!("expected RetiredKey time_column for {value}, got {other}"),
        }
    }
}

#[test]
fn sample_json_names_events() {
    let err = OrgDocument::from_authored(SAMPLE_JSON).expect_err("sample");
    match err {
        OrgError::RetiredKey { key, .. } => assert_eq!(key, "events"),
        other => panic!("expected RetiredKey events, got {other}"),
    }
}

#[test]
fn unknown_top_level_key_without_retired() {
    let json = r#"{"sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}}, "nope": 1}"#;
    let msg = err_display(json);
    assert!(
        msg.contains("nope") || msg.contains("unknown field"),
        "{msg}"
    );
}

#[test]
fn unknown_parse_field_key() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "stream": {"workflows": [{"name": "w", "tables": [{
            "name": "t",
            "operation": "parse",
            "from": "s_a",
            "parse_model": {"fields": [
                {"name": "x", "path": "x", "ty": "Str", "extra": 1}
            ]}
        }]}]}
    }"#;
    let msg = err_display(json);
    assert!(
        msg.contains("extra") || msg.contains("unknown field"),
        "{msg}"
    );
}

#[test]
fn empty_sources() {
    let msg = err_display(r#"{"sources": {}, "stream": {"workflows": []}}"#);
    assert!(msg.contains("sources"), "{msg}");
}

#[test]
fn a_document_of_tables_alone_omits_sources_and_anything_else_does_not() {
    let lake_only = json!({"tables": {"orders": valid_table()}}).to_string();
    let doc = OrgDocument::from_authored(&lake_only).expect("tables alone decode");
    assert!(doc.sources.is_empty());
    doc.validate_structure().expect("structure");

    let with_stream = json!({
        "tables": {"orders": valid_table()},
        "stream": {"workflows": []}
    })
    .to_string();
    assert!(OrgDocument::from_authored(&with_stream).is_err());
}

#[test]
fn type_not_kafka() {
    let json = wrap_sources(r#"{"s": {"type": "mqtt", "streams": [{"name": "a"}]}}"#);
    OrgDocument::from_authored(&json).expect_err("not kafka");
}

#[test]
fn empty_streams() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": []}}"#);
    let err = OrgDocument::from_authored(&json).expect_err("empty streams");
    match err {
        OrgError::EmptyStreams { id } => assert_eq!(id, "s"),
        other => panic!("{other}"),
    }
}

#[test]
fn duplicate_stream_name() {
    let json =
        wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}, {"name": "a"}]}}"#);
    let err = OrgDocument::from_authored(&json).expect_err("dup name");
    match err {
        OrgError::DuplicateStreamName { id, name } => {
            assert_eq!(id, "s");
            assert_eq!(name, "a");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn duplicate_label_across_sources() {
    let json = wrap_sources(
        r#"{
            "a": {"type": "kafka", "streams": [{"name": "x"}]},
            "b": {"type": "kafka", "streams": [{"name": "x", "label": "a_x"}]}
        }"#,
    );
    let err = OrgDocument::from_authored(&json).expect_err("dup label");
    match err {
        OrgError::DuplicateLabel { label } => assert_eq!(label, "a_x"),
        other => panic!("{other}"),
    }
}

#[test]
fn empty_workflow_tables() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "stream": {"workflows": [{"name": "w", "tables": []}]}
    }"#;
    let err = OrgDocument::from_authored(json).expect_err("empty tables");
    match err {
        OrgError::EmptyTables { name } => assert_eq!(name, "w"),
        other => panic!("{other}"),
    }
}

#[test]
fn non_identifier_names() {
    let cases: &[(&str, &str)] = &[
        (
            r#"{"sources": {"s-1": {"type": "kafka", "streams": [{"name": "a"}]}}}"#,
            "source id",
        ),
        (
            r#"{"sources": {"s": {"type": "kafka", "streams": [{"name": "a-b"}]}}}"#,
            "stream name",
        ),
        (
            r#"{"sources": {"s": {"type": "kafka", "streams": [{"name": "a", "label": "a.b"}]}}}"#,
            "stream label",
        ),
        (
            r#"{
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "stream": {"workflows": [{"name": "w-1", "tables": [
                    {"name": "t", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}}
                ]}]}
            }"#,
            "workflow name",
        ),
        (
            r#"{
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "stream": {"workflows": [{"name": "w", "tables": [
                    {"name": "t-1", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}}
                ]}]}
            }"#,
            "table name",
        ),
        (
            r#"{
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "stream": {"workflows": [{"name": "w", "tables": [{
                    "name": "t", "operation": "parse", "from": "s-a",
                    "parse_model": {"fields": [{"name": "x", "path": "x", "ty": "Str"}]}
                }]}]}
            }"#,
            "parse from",
        ),
        (
            r#"{
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "stream": {"workflows": [{"name": "w", "tables": [{
                    "name": "t", "operation": "parse", "from": "s_a",
                    "parse_model": {"fields": [{"name": "x-1", "path": "x", "ty": "Str"}]}
                }]}]}
            }"#,
            "parse field name",
        ),
        (
            r#"{
                "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
                "stream": {"workflows": [{"name": "w", "tables": [{
                    "name": "t", "operation": "parse", "from": "s_a",
                    "parse_model": {"key": "k-1", "fields": [{"name": "x", "path": "x", "ty": "Str"}]}
                }]}]}
            }"#,
            "parse key",
        ),
    ];
    for (json, what) in cases {
        let err = OrgDocument::from_authored(json).expect_err(what);
        match err {
            OrgError::NotIdentifier { what: got, .. } => assert_eq!(got, *what, "{json}"),
            other => panic!("{what}: {other}"),
        }
    }
}

#[test]
fn dotted_parse_path() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "stream": {"workflows": [{"name": "w", "tables": [{
            "name": "t", "operation": "parse", "from": "s_a",
            "parse_model": {"fields": [{"name": "x", "path": "body.machine_id", "ty": "Str"}]}
        }]}]}
    }"#;
    let err = OrgDocument::from_authored(json).expect_err("dotted path");
    match err {
        OrgError::NestedPath { name, path } => {
            assert_eq!(name, "x");
            assert_eq!(path, "body.machine_id");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn defaults() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "stream": {"workflows": [{"name": "w", "tables": [{
            "name": "t", "operation": "parse", "from": "s_a",
            "parse_model": {"fields": [{"name": "x", "path": "x", "ty": "Str"}]}
        }]}]}
    }"#;
    let doc = OrgDocument::from_authored(json).expect("defaults");
    let StreamTable::Parse(parse) = &doc.stream.as_ref().unwrap().workflows[0].tables[0] else {
        panic!("parse");
    };
    assert!(parse.parse_model.fields[0].required);
}

#[test]
fn omitted_stream_lakehouse() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}]}}"#);
    let doc = OrgDocument::from_authored(&json).expect("omitted");
    assert!(doc.stream.is_none());
}

fn demo_with_sinks(sinks: Value) -> String {
    let mut value: Value = serde_json::from_str(DEMO_JSON).unwrap();
    value
        .as_object_mut()
        .expect("object")
        .insert("sinks".into(), sinks);
    value.to_string()
}

fn two_sinks() -> Value {
    json!({
        "warehouse": {
            "type": "postgresql",
            "host": "serving.acme.internal",
            "user": "stair",
            "password": "acme_serving_pw",
            "database": "acme",
            "exports": ["piece", "piece_done"]
        },
        "metrics": {
            "type": "timescaledb",
            "host": "metrics.acme.internal",
            "user": "stair",
            "password": "acme_metrics_pw",
            "database": "acme",
            "exports": ["piece"]
        }
    })
}

fn pg_params(sink: &Sink) -> &PostgresParams {
    match &sink.params {
        SinkParams::Postgres(params) => params,
        SinkParams::Influx(_) | SinkParams::Webhook { .. } => panic!("expected postgres params"),
    }
}

fn decode_sinks(sinks: Value) -> OrgDocument {
    OrgDocument::from_authored(&demo_with_sinks(sinks)).expect("decode")
}

fn refuse_sinks(sinks: Value) -> OrgError {
    OrgDocument::from_authored(&demo_with_sinks(sinks)).expect_err("refuse")
}

#[test]
fn demo_plus_two_sinks_defaults_and_exports_of() {
    let doc = decode_sinks(two_sinks());
    assert_eq!(doc.sinks.len(), 2);
    let warehouse = doc.sinks.get("warehouse").expect("warehouse");
    assert_eq!(warehouse.kind, SinkKind::Postgresql);
    let params = pg_params(warehouse);
    assert_eq!(params.port, 5432);
    assert_eq!(params.schema, "public");
    assert_eq!(params.ssl_mode, SslMode::Disabled);
    let metrics = doc.sinks.get("metrics").expect("metrics");
    assert_eq!(metrics.kind, SinkKind::Timescaledb);
    let params = pg_params(metrics);
    assert_eq!(params.port, 5432);
    assert_eq!(params.schema, "public");
    assert_eq!(params.ssl_mode, SslMode::Disabled);

    let piece: Vec<_> = doc.exports_of("piece").collect();
    assert_eq!(piece.len(), 2);
    let done: Vec<_> = doc.exports_of("piece_done").collect();
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].kind, SinkKind::Postgresql);
    assert_eq!(doc.exports_of("state").count(), 0);
}

#[test]
fn type_outside_four_values_refuses() {
    let err = refuse_sinks(json!({
        "warehouse": {
            "type": "mysql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db"
        }
    }));
    let msg = err.to_string();
    assert!(
        msg.contains("mysql") || msg.contains("unknown variant"),
        "{msg}"
    );
}

#[test]
fn influxdb_decodes_opaque_body() {
    let doc = decode_sinks(json!({
        "metrics": {
            "type": "influxdb",
            "url": "http://influx.internal",
            "org": "acme",
            "bucket": "raw"
        }
    }));
    let sink = doc.sinks.get("metrics").expect("metrics");
    assert_eq!(sink.kind, SinkKind::Influxdb);
    assert!(sink.exports.is_empty());
    match &sink.params {
        SinkParams::Influx(body) => {
            assert_eq!(
                body.get("url").and_then(Value::as_str),
                Some("http://influx.internal")
            );
            assert_eq!(body.get("org").and_then(Value::as_str), Some("acme"));
            assert_eq!(body.get("bucket").and_then(Value::as_str), Some("raw"));
            assert!(!body.contains_key("type"));
            assert!(!body.contains_key("exports"));
        }
        SinkParams::Postgres(_) | SinkParams::Webhook { .. } => {
            panic!("expected opaque influx body")
        }
    }
}

fn one_pg(password: Value) -> Value {
    json!({
        "warehouse": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": password,
            "database": "db"
        }
    })
}

#[test]
fn password_empty_refuses() {
    let err = refuse_sinks(one_pg(json!("")));
    let msg = err.to_string();
    assert!(msg.contains("empty"), "{msg}");
}

#[test]
fn password_named_object_refuses() {
    OrgDocument::from_authored(&demo_with_sinks(one_pg(
        json!({"Named": "acme_serving_pw"}),
    )))
    .expect_err("wire spelling is not authored");
}

#[test]
fn password_whitespace_refuses() {
    let err = refuse_sinks(one_pg(json!("acme serving pw")));
    let msg = err.to_string();
    assert!(msg.contains("whitespace"), "{msg}");
}

/// P13.7 ticket 12b (SV9): a document cannot name a secret outside the org's folder.
#[test]
fn org_secret_password_names_outside_one_file_refuse() {
    let long = "a".repeat(129);
    for name in [
        "../x",
        "a/b",
        ".hidden",
        "/etc/passwd",
        long.as_str(),
        "a..b",
    ] {
        let err = refuse_sinks(one_pg(json!(name)));
        let msg = err.to_string();
        assert!(msg.contains("must be 1 to 128"), "{name:?}: {msg}");
    }
    for name in [
        "acme_serving_pw",
        "acme.serving-pw",
        "acme.",
        &"a".repeat(128),
    ] {
        assert!(SecretName::parse(name).is_ok(), "{name:?}");
    }
}

#[test]
fn unknown_export_names_sink_and_name() {
    let err = refuse_sinks(json!({
        "warehouse": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db",
            "exports": ["no_such_table"]
        }
    }));
    match err {
        OrgError::UnknownExport { sink, name } => {
            assert_eq!(sink, "warehouse");
            assert_eq!(name, "no_such_table");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn duplicate_export_inside_one_sink_refuses() {
    let err = refuse_sinks(json!({
        "warehouse": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db",
            "exports": ["piece", "piece"]
        }
    }));
    match err {
        OrgError::DuplicateExport { sink, name } => {
            assert_eq!(sink, "warehouse");
            assert_eq!(name, "piece");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn same_export_in_two_sinks_decodes() {
    let doc = decode_sinks(two_sinks());
    assert_eq!(doc.exports_of("piece").count(), 2);
}

#[test]
fn ambiguous_export_names_both_kinds() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a", "label": "t"}]}},
        "stream": {"workflows": [{"name": "w", "tables": [{"name": "t", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}}]}]},
        "sinks": {
            "warehouse": {
                "type": "postgresql",
                "host": "h",
                "user": "u",
                "password": "pw",
                "database": "db",
                "exports": ["t"]
            }
        }
    }"#;
    let err = OrgDocument::from_authored(json).expect_err("ambiguous");
    match err {
        OrgError::AmbiguousExport { sink, name, kinds } => {
            assert_eq!(sink, "warehouse");
            assert_eq!(name, "t");
            assert!(kinds.contains("source-stream label"), "{kinds}");
            assert!(kinds.contains("stream table"), "{kinds}");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn label_table_collision_without_export_still_decodes() {
    let json = r#"{
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a", "label": "t"}]}},
        "stream": {"workflows": [{"name": "w", "tables": [{"name": "t", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}}]}]}
    }"#;
    OrgDocument::from_authored(json).expect("collision without export is a plan/admit rule");
}

#[test]
fn non_identifier_sink_key_refuses() {
    let err = refuse_sinks(json!({
        "ware-house": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db"
        }
    }));
    match err {
        OrgError::NotIdentifier { what, name } => {
            assert_eq!(what, "sink key");
            assert_eq!(name, "ware-house");
        }
        other => panic!("{other}"),
    }
}

#[test]
fn sink_key_with_colon_refuses() {
    let err = refuse_sinks(json!({
        "ware:house": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db"
        }
    }));
    match err {
        OrgError::SinkKeyColon { name } => assert_eq!(name, "ware:house"),
        other => panic!("{other}"),
    }
}

#[test]
fn republished_demo_is_empty_without_exports() {
    assert!(authored_demo().republished().is_empty());
}

#[test]
fn republished_with_execution_export() {
    let doc = decode_sinks(json!({
        "warehouse": {
            "type": "postgresql",
            "host": "h",
            "user": "u",
            "password": "pw",
            "database": "db",
            "exports": ["execution"]
        }
    }));
    assert_eq!(doc.republished(), BTreeSet::from(["execution"]));
}

#[test]
fn absent_sinks_decodes_as_no_destinations() {
    let doc = authored_demo();
    assert!(doc.sinks.is_empty());
    assert_eq!(doc.exports_of("piece").count(), 0);
}

#[test]
fn parse_authored_matches_from_authored_derived_fields() {
    let default_json = wrap_sources(
        r#"{
            "cnc": {
                "type": "kafka",
                "streams": [{ "name": "state" }]
            }
        }"#,
    );
    let override_json = wrap_sources(
        r#"{
            "cnc": {
                "type": "kafka",
                "streams": [{ "name": "state", "label": "cnc_state" }]
            }
        }"#,
    );
    for json in [&default_json, &override_json] {
        let parsed = OrgDocument::parse_authored(json).expect("parse");
        let authored = OrgDocument::from_authored(json).expect("from_authored");
        let parsed_stream = &parsed.sources["cnc"].streams[0];
        let authored_stream = &authored.sources["cnc"].streams[0];
        assert_eq!(parsed_stream.label(), authored_stream.label());
    }
    let parsed_default = OrgDocument::parse_authored(&default_json).expect("parse default");
    assert_eq!(
        parsed_default.sources["cnc"].streams[0].label(),
        "cnc_state"
    );
    let parsed_override = OrgDocument::parse_authored(&override_json).expect("parse override");
    assert_eq!(
        parsed_override.sources["cnc"].streams[0].label(),
        "cnc_state"
    );
}

fn parse_then_structure(json: &str) -> Result<OrgDocument, OrgError> {
    let doc = OrgDocument::parse_authored(json)?;
    doc.validate_structure()?;
    Ok(doc)
}

#[test]
fn validate_structure_skips_managed_label_orders() {
    let orders = wrap_sources(
        r#"{
            "s": {
                "type": "kafka",
                "streams": [{ "name": "a", "label": "Orders" }]
            }
        }"#,
    );
    parse_then_structure(&orders).expect("NAMES path accepts Orders");
    OrgDocument::from_authored(&orders).expect("legacy identifier still accepts Orders");

    let dotted_label = wrap_sources(
        r#"{
            "s": {
                "type": "kafka",
                "streams": [{ "name": "a", "label": "a.b" }]
            }
        }"#,
    );
    let err = OrgDocument::from_authored(&dotted_label).expect_err("legacy");
    match err {
        OrgError::NotIdentifier { what, name } => {
            assert_eq!(what, "stream label");
            assert_eq!(name, "a.b");
        }
        other => panic!("{other}"),
    }
    parse_then_structure(&dotted_label).expect("structure skips stream label");
}

#[test]
fn empty_streams_refused_on_both_paths() {
    let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": []}}"#);
    match OrgDocument::from_authored(&json) {
        Err(OrgError::EmptyStreams { id }) => assert_eq!(id, "s"),
        other => panic!("{other:?}"),
    }
    match parse_then_structure(&json) {
        Err(OrgError::EmptyStreams { id }) => assert_eq!(id, "s"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn source_id_error_precedes_empty_streams() {
    let json = wrap_sources(r#"{"s-1": {"type": "kafka", "streams": []}}"#);
    let err = OrgDocument::from_authored(&json).expect_err("first error");
    match err {
        OrgError::NotIdentifier { what, name } => {
            assert_eq!(what, "source id");
            assert_eq!(name, "s-1");
        }
        other => panic!("{other}"),
    }
}

fn tables_doc(entry: Value) -> String {
    json!({
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
        "tables": {"orders": entry}
    })
    .to_string()
}

fn valid_table() -> Value {
    json!({
        "kind": "operational",
        "key": ["order_id"],
        "columns": [
            {"name": "order_id", "type": "bigint", "nullable": false},
            {"name": "total", "type": "double precision"}
        ]
    })
}

fn with(field: &str, value: Value) -> Value {
    let mut entry = valid_table();
    entry[field] = value;
    entry
}

#[test]
fn tables_decode_with_nullable_defaulting_to_true() {
    let doc = OrgDocument::from_authored(&tables_doc(valid_table())).expect("tables");

    let orders = doc.tables.get("orders").expect("orders");
    assert_eq!(orders.kind, TableEntryKind::Operational);
    assert_eq!(orders.effective_write(), TableWrite::Upsert);
    assert_eq!(orders.key, ["order_id"]);
    assert_eq!(
        orders.columns,
        [
            ColumnEntry {
                name: "order_id".to_owned(),
                ty: ColumnType::Bigint,
                nullable: false
            },
            ColumnEntry {
                name: "total".to_owned(),
                ty: ColumnType::DoublePrecision,
                nullable: true
            },
        ]
    );
}

#[test]
fn a_document_without_tables_decodes_with_none() {
    let mut value: Value = serde_json::from_str(DEMO_JSON).unwrap();
    value.as_object_mut().unwrap().remove("tables");
    let doc = OrgDocument::from_authored(&value.to_string()).expect("no tables");
    assert!(doc.tables.is_empty());
}

#[test]
fn every_d14_refusal_differs_from_the_valid_fixture_in_one_field() {
    let append_with_key = {
        let mut entry = with("write", json!("append_only"));
        entry["key"] = json!(["order_id"]);
        entry
    };
    let same_name_as_a_source_label = json!({
        "sources": {"s": {"type": "kafka", "streams": [{"name": "a", "label": "orders"}]}},
        "tables": {"orders": valid_table()}
    })
    .to_string();
    let refused = [
        tables_doc(with("kind", json!("external"))),
        tables_doc({
            let mut entry = valid_table();
            entry["producer"] = json!("parse");
            entry
        }),
        tables_doc(append_with_key),
        tables_doc(with("columns", json!([]))),
        same_name_as_a_source_label,
    ];

    for document in &refused {
        assert!(OrgDocument::from_authored(document).is_err(), "{document}");
        let structure =
            OrgDocument::parse_authored(document).and_then(|doc| doc.validate_structure());
        assert!(structure.is_err(), "{document}");
    }
}

#[test]
fn tables_refuse_a_key_that_is_not_a_declared_non_null_column() {
    for key in [json!(["missing"]), json!(["total"])] {
        let err = OrgDocument::from_authored(&tables_doc(with("key", key))).expect_err("key");

        assert!(matches!(err, OrgError::KeyColumns { .. }), "{err}");
    }
}

#[test]
fn tables_refuse_a_name_used_by_a_stream_table() {
    let mut value: Value = serde_json::from_str(DEMO_JSON).expect("json");
    value["tables"] = json!({"Piece": valid_table()});

    let err = OrgDocument::from_authored(&value.to_string()).expect_err("two sections");

    assert!(matches!(err, OrgError::TableNameConflict { name } if name == "Piece"));
}

#[test]
fn tables_refuse_duplicate_column_names() {
    let columns = json!([
        {"name": "order_id", "type": "bigint", "nullable": false},
        {"name": "order_id", "type": "text"}
    ]);

    let err = OrgDocument::from_authored(&tables_doc(with("columns", columns))).expect_err("dup");

    assert!(matches!(err, OrgError::DuplicateColumn { .. }), "{err}");
}

#[test]
fn the_twelve_column_tokens_decode() {
    for token in ["date", "interval", "jsonb"] {
        let err = tokens_on("lake", token).expect_err(token);
        assert!(
            matches!(err, OrgError::UnsupportedColumnType { .. }),
            "{err}"
        );
    }
}

fn tokens_on(kind: &str, token: &str) -> Result<OrgDocument, OrgError> {
    let columns = json!([
        {"name": "id", "type": "bigint", "nullable": false},
        {"name": "c", "type": token}
    ]);
    let mut entry = with("columns", columns);
    entry["kind"] = json!(kind);
    if kind == "lake" {
        entry["write"] = json!("append_only");
        entry["key"] = json!([]);
    } else {
        entry["key"] = json!(["id"]);
    }
    OrgDocument::from_authored(&tables_doc(entry))
}

#[test]
fn ct_org_support_matrix() {
    for kind in ["lake", "operational"] {
        for ty in ColumnType::SUPPORTED {
            tokens_on(kind, ty.token()).unwrap_or_else(|e| panic!("{kind} {}: {e}", ty.token()));
        }
        for token in ["date", "interval", "jsonb"] {
            let err = tokens_on(kind, token).expect_err(token).to_string();
            assert!(err.contains(kind) && err.contains("bigint, "), "{err}");
        }
    }
}

#[test]
fn ct_org_bytea_key_refused() {
    let columns = |ty: &str| json!([{"name": "k", "type": ty, "nullable": false}]);
    let mut entry = with("columns", columns("bytea"));
    entry["key"] = json!(["k"]);
    let err = OrgDocument::from_authored(&tables_doc(entry)).expect_err("bytea key");
    assert!(matches!(err, OrgError::ByteaKey { .. }), "{err}");

    let mut entry = with("columns", columns("text"));
    entry["key"] = json!(["k"]);
    OrgDocument::from_authored(&tables_doc(entry)).expect("text key");
}

#[test]
fn ct_org_typo_names_table_column_and_nearest() {
    let columns = json!([{"name": "paid_at", "type": "timestmap"}]);
    let err = OrgDocument::from_authored(&tables_doc(with("columns", columns)))
        .expect_err("typo")
        .to_string();
    for part in ["orders", "paid_at", "did you mean `timestamp`"] {
        assert!(err.contains(part), "{err}");
    }

    tokens_on("lake", "timestamp").expect("baseline");
    let err = tokens_on("lake", "Timestamp")
        .expect_err("case")
        .to_string();
    assert!(err.contains("did you mean `timestamp`"), "{err}");
}

#[test]
fn ct_org_decimal_tokens_get_a_pointer() {
    for token in ["numeric", "numeric(10,2)", "decimal(10,2)"] {
        let err = tokens_on("lake", token).expect_err(token).to_string();
        assert!(err.contains("bigint minor units"), "{token}: {err}");
    }
    tokens_on("lake", "bigint").expect("baseline");
}

#[test]
fn tables_refuse_a_column_that_is_not_a_plain_identifier() {
    let columns = json!([{"name": "order id", "type": "bigint", "nullable": false}]);
    let mut entry = with("columns", columns);
    entry["key"] = json!([]);
    entry["write"] = json!("append_only");

    let err = OrgDocument::from_authored(&tables_doc(entry)).expect_err("ident");

    assert!(matches!(err, OrgError::NotIdentifier { .. }), "{err}");
}

#[test]
fn tables_refuse_two_names_that_fold_together() {
    let mut value: Value = serde_json::from_str(&tables_doc(valid_table())).expect("json");
    value["tables"]["Orders"] = valid_table();

    let err = OrgDocument::from_authored(&value.to_string()).expect_err("fold");

    assert!(matches!(err, OrgError::TableNameConflict { .. }), "{err}");
}

#[test]
fn a_retire_only_document_decodes() {
    let id = "00000000-0000-0000-0000-000000000001";
    let doc = OrgDocument::from_authored(&format!(
        r#"{{"retire":[{{"label":"orders","table_id":"{id}"}}]}}"#
    ))
    .expect("retire alone");

    assert_eq!(doc.retire[0].label, "orders");
    assert_eq!(doc.retire[0].table_id, id);
}

#[test]
fn a_document_with_stream_and_no_sources_still_fails_even_with_retire() {
    let doc = r#"{"stream":{"workflows":[]},"retire":[{"label":"a","table_id":"x"}]}"#;

    assert!(matches!(
        OrgDocument::from_authored(doc),
        Err(OrgError::EmptySources)
    ));
}

fn parse_doc(upsert: &str, fields: &str) -> String {
    format!(
        r#"{{"sources":{{"s":{{"type":"kafka","streams":[{{"name":"a"}}]}}}},
        "stream":{{"workflows":[{{"name":"w","tables":[{{
            "name":"t","operation":"parse","from":"s_a",
            "upsert_constraints":{upsert},
            "parse_model":{{"fields":{fields}}}}}]}}]}}}}"#
    )
}

fn field(name: &str, required: bool, key: Option<&str>) -> String {
    let key = key.map_or(String::new(), |key| format!(r#","encrypt_key":"{key}""#));
    format!(r#"{{"name":"{name}","path":"{name}","ty":"Str","required":{required}{key}}}"#)
}

fn parse_table(upsert: &str, fields: &[String]) -> ParseTable {
    let doc = OrgDocument::from_authored(&parse_doc(upsert, &format!("[{}]", fields.join(","))))
        .expect("table decodes");
    let StreamTable::Parse(parse) = doc
        .stream
        .expect("stream")
        .workflows
        .remove(0)
        .tables
        .remove(0)
    else {
        panic!("parse table");
    };
    parse
}

/// PA-PS1, PA-PSP1, PA-P61-2 and the key-name half of PA-P61-3 refuse on `validate` and
/// on `validate_structure`.
#[test]
fn an_encrypting_parse_table_is_refused_by_both_validators() {
    let key = "acme.k1";
    let cases = [
        (
            "no upsert key",
            "[]",
            vec![field("id", true, None), field("owner", true, Some(key))],
            "an encrypted field needs upsert_constraints",
        ),
        (
            "encrypted upsert column",
            r#"["owner"]"#,
            vec![field("owner", true, Some(key))],
            "upsert column `owner` is encrypted",
        ),
        (
            "upsert column in another case",
            r#"["OWNER"]"#,
            vec![field("owner", true, Some(key))],
            "upsert column `OWNER` is encrypted",
        ),
        (
            "optional upsert column",
            r#"["id"]"#,
            vec![field("id", false, None)],
            "upsert column `id` must be a required field",
        ),
        (
            "two key names",
            r#"["id"]"#,
            vec![
                field("id", true, None),
                field("a", true, Some(key)),
                field("b", true, Some("acme.k2")),
            ],
            "more than one distinct encrypt_key",
        ),
        (
            "empty key name",
            r#"["id"]"#,
            vec![field("id", true, None), field("a", true, Some(""))],
            "encrypt_key is not a secret name",
        ),
        (
            "key name with whitespace",
            r#"["id"]"#,
            vec![field("id", true, None), field("a", true, Some("acme k"))],
            "encrypt_key is not a secret name",
        ),
    ];
    for (what, upsert, fields, message) in cases {
        let json = parse_doc(upsert, &format!("[{}]", fields.join(",")));
        let shown = err_display(&json);
        assert!(shown.contains(message), "{what}: {shown}");
        let parsed = OrgDocument::parse_authored(&json).expect("decodes");
        let shown = parsed.validate_structure().expect_err(what).to_string();
        assert!(shown.contains(message), "{what} (structure): {shown}");
    }
}

#[test]
fn an_upsert_column_that_is_no_field_is_not_an_optional_key() {
    let json = parse_doc(r#"["k"]"#, &format!("[{}]", field("id", false, None)));

    assert!(OrgDocument::from_authored(&json).is_ok());
}

#[test]
fn one_key_name_on_several_fields_with_a_plain_upsert_key_is_accepted() {
    let fields = [
        field("id", true, None),
        field("a", true, Some("acme.k1")),
        field("b", false, Some("acme.k1")),
    ];
    let json = parse_doc(r#"["id"]"#, &format!("[{}]", fields.join(",")));

    assert!(OrgDocument::from_authored(&json).is_ok());
    assert!(
        OrgDocument::parse_authored(&json)
            .expect("decodes")
            .validate_structure()
            .is_ok()
    );
}

#[test]
fn an_encrypt_key_needs_the_org_prefix_and_a_separator() {
    let doc = |key: &str| {
        let fields = [field("id", true, None), field("a", true, Some(key))];
        OrgDocument::from_authored(&parse_doc(r#"["id"]"#, &format!("[{}]", fields.join(","))))
            .expect("decodes")
    };
    for key in ["acme.k", "acme_k", "acme-k", "ACME.k"] {
        assert!(doc(key).require_org_encrypt_keys("acme").is_ok(), "{key}");
    }
    for key in ["acmek", "acme", "other.k", "acm.k", "ac", "k.acme"] {
        let err = doc(key).require_org_encrypt_keys("acme").expect_err(key);
        assert!(
            matches!(&err, OrgError::ForeignEncryptKey { table, field } if table == "t" && field == "a"),
            "{key}: {err}"
        );
    }
}

#[test]
fn a_revision_may_add_an_optional_field_and_nothing_else() {
    let base = [field("id", true, None), field("a", true, Some("acme.k1"))];
    let prev = parse_table(r#"["id"]"#, &base);
    let with = |fields: Vec<String>| parse_table(r#"["id"]"#, &fields);

    let added_optional = with([base.to_vec(), vec![field("n", false, None)]].concat());
    assert!(check_parse_revision(&prev, &added_optional).is_ok());
    assert!(check_parse_revision(&prev, &prev).is_ok());

    let refused = [
        (
            "added required",
            [base.to_vec(), vec![field("n", true, None)]].concat(),
            "n",
        ),
        ("removed", vec![field("id", true, None)], "a"),
        (
            "required flag",
            vec![field("id", true, None), field("a", false, Some("acme.k1"))],
            "a",
        ),
        (
            "encrypt key",
            vec![field("id", true, None), field("a", true, Some("acme.k2"))],
            "a",
        ),
        (
            "key dropped",
            vec![field("id", true, None), field("a", true, None)],
            "a",
        ),
    ];
    for (what, fields, name) in refused {
        let err = check_parse_revision(&prev, &with(fields)).expect_err(what);
        assert!(
            matches!(&err, OrgError::ParseFieldChange { table, field } if table == "t" && field == name),
            "{what}: {err}"
        );
    }
    let retyped = with(vec![
        field("id", true, None),
        field("a", true, Some("acme.k1")).replace("Str", "Int"),
    ]);
    assert!(matches!(
        check_parse_revision(&prev, &retyped),
        Err(OrgError::ParseFieldChange { .. })
    ));
}

/// The controller writes `ParseTable` into a spec input the worker reads back.
#[test]
fn a_parse_table_round_trips_through_json() {
    let fields = [field("id", true, None), field("a", false, Some("acme.k1"))];
    let table = parse_table(r#"["id"]"#, &fields);

    let wire = serde_json::to_value(&table).expect("serializes");
    let back: ParseTable = serde_json::from_value(wire).expect("deserializes");

    assert_eq!(back, table);
}

fn lake_append(partition: Option<&str>) -> Value {
    let mut entry = json!({
        "kind": "lake",
        "write": "append_only",
        "columns": [
            {"name": "id", "type": "bigint"},
            {"name": "at", "type": "timestamptz"},
            {"name": "ratio", "type": "double precision"},
            {"name": "blob", "type": "bytea"},
            {"name": "n", "type": "integer"},
            {"name": "label", "type": "varchar"},
            {"name": "ts", "type": "timestamp"},
            {"name": "note", "type": "text"},
            {"name": "flag", "type": "boolean"}
        ]
    });
    if let Some(name) = partition {
        entry["partition"] = json!(name);
    }
    entry
}

/// A keyed Lake entry over `lake_append`'s columns, with `id` as the key.
fn lake_keyed(partition: Option<&str>) -> Value {
    let mut entry = lake_append(partition);
    entry["write"] = json!("upsert");
    entry["key"] = json!(["id"]);
    entry["columns"][0]["nullable"] = json!(false);
    entry
}

#[test]
fn org_lake_keyed_table_decodes() {
    let doc = OrgDocument::from_authored(&tables_doc(lake_keyed(None))).expect("keyed lake");

    assert_eq!(doc.tables["orders"].kind, TableEntryKind::Lake);
    assert_eq!(doc.tables["orders"].effective_write(), TableWrite::Upsert);
}

#[test]
fn org_lake_keyed_partition_is_the_key_or_a_time_column() {
    for column in ["id", "at", "ts"] {
        OrgDocument::from_authored(&tables_doc(lake_keyed(Some(column))))
            .unwrap_or_else(|err| panic!("{column}: {err}"));
    }
    for column in ["n", "label", "note"] {
        let err =
            OrgDocument::from_authored(&tables_doc(lake_keyed(Some(column)))).expect_err(column);
        assert!(
            err.to_string()
                .contains("partitions by its key or one time column"),
            "{column}: {err}"
        );
    }
}

#[test]
fn keyless_operational_refuses_write_and_accepts_no_key() {
    for write in ["append_only", "upsert"] {
        let mut entry = valid_table();
        entry["write"] = json!(write);
        let err = OrgDocument::from_authored(&tables_doc(entry)).expect_err(write);
        assert!(matches!(err, OrgError::OperationalWrite { .. }), "{err}");
    }
    let mut keyless = valid_table();
    keyless["key"] = json!([]);
    let doc = OrgDocument::from_authored(&tables_doc(keyless)).expect("keyless operational");
    assert_eq!(
        doc.tables["orders"].effective_write(),
        TableWrite::AppendOnly
    );

    OrgDocument::from_authored(&tables_doc(valid_table())).expect("keyed operational");
    OrgDocument::from_authored(&tables_doc(lake_append(None))).expect("lake append_only");
}

#[test]
fn keyless_lake_write_must_agree_with_its_key() {
    let mut upsert_no_key = lake_append(None);
    upsert_no_key["write"] = json!("upsert");
    let err = OrgDocument::from_authored(&tables_doc(upsert_no_key)).expect_err("upsert");
    assert!(matches!(err, OrgError::UpsertKey { .. }), "{err}");

    let mut append_key = lake_append(None);
    append_key["key"] = json!(["id"]);
    let err = OrgDocument::from_authored(&tables_doc(append_key)).expect_err("append");
    assert!(matches!(err, OrgError::AppendOnlyKey { .. }), "{err}");
}

#[test]
fn org_lake_append_only_decodes_and_an_operational_upsert_still_does() {
    let lake = OrgDocument::from_authored(&tables_doc(lake_append(None))).expect("append only");
    assert_eq!(lake.tables["orders"].kind, TableEntryKind::Lake);
    assert_eq!(lake.tables["orders"].partition, None);
    OrgDocument::from_authored(&tables_doc(valid_table())).expect("operational upsert");
}

#[test]
fn org_lake_partition_accepts_the_six_partitionable_types() {
    for column in ["at", "ts", "n", "id", "label", "note"] {
        let doc = OrgDocument::from_authored(&tables_doc(lake_append(Some(column))))
            .unwrap_or_else(|err| panic!("{column}: {err}"));
        assert_eq!(doc.tables["orders"].partition.as_deref(), Some(column));
    }
}

#[test]
fn org_lake_partition_refuses_a_type_an_unknown_column_and_an_operational_table() {
    for column in ["ratio", "blob", "flag", "nope"] {
        let err =
            OrgDocument::from_authored(&tables_doc(lake_append(Some(column)))).expect_err(column);
        assert!(
            matches!(err, OrgError::BadPartition { .. }),
            "{column}: {err}"
        );
    }
    let mut operational = valid_table();
    operational["partition"] = json!("order_id");
    let err = OrgDocument::from_authored(&tables_doc(operational)).expect_err("operational");
    assert!(matches!(err, OrgError::BadPartition { .. }), "{err}");
}

fn export_doc(table: Value, sink: Value) -> String {
    json!({"tables": {"orders": table}, "sinks": {"warehouse": sink}}).to_string()
}

fn pg_export() -> Value {
    json!({
        "type": "postgresql", "host": "h", "user": "u", "password": "pw",
        "database": "db", "exports": ["orders"]
    })
}

#[test]
fn postgres_sink_exports_lake_and_operational_tables_and_influx_refuses_them() {
    for table in [lake_keyed(None), valid_table()] {
        let doc = OrgDocument::from_authored(&export_doc(table.clone(), pg_export()))
            .expect("postgresql exports a Stair table");
        assert_eq!(doc.exports_of("orders").count(), 1);

        let influx = json!({"type": "influxdb", "exports": ["orders"]});
        match OrgDocument::from_authored(&export_doc(table, influx)).expect_err("influx refuses") {
            OrgError::InfluxStairTableExport { sink, name } => {
                assert_eq!((sink.as_str(), name.as_str()), ("warehouse", "orders"));
            }
            other => panic!("{other}"),
        }
    }
}

#[test]
fn http_sink_takes_no_connection_fields_and_exports_only_stair_tables() {
    for table in [lake_keyed(None), valid_table()] {
        let webhook = json!({"type":"webhook", "exports": ["orders"]});
        let doc = OrgDocument::from_authored(&export_doc(table, webhook)).expect("webhook exports");
        assert_eq!(doc.exports_of("orders").count(), 1);
    }

    let host = json!({"type":"webhook", "host": "h", "exports": ["orders"]});
    let err = OrgDocument::from_authored(&export_doc(lake_keyed(None), host))
        .expect_err("webhook has no connection fields");
    assert!(err.to_string().contains("no connection fields"), "{err}");

    let doc = json!({
        "tables": {"orders": lake_keyed(None)},
        "sinks": {"notify": {"type":"webhook", "exports": ["nowhere"]}}
    });
    let err = OrgDocument::from_authored(&doc.to_string()).expect_err("unknown export");
    assert!(matches!(err, OrgError::UnknownExport { .. }), "{err}");
}

fn http_doc(sink: Value) -> String {
    export_doc(valid_table(), sink)
}

fn http_fields(fields: Value) -> Value {
    json!({"type":"webhook", "exports": ["orders"], "fields": fields})
}

#[test]
fn http_type_integrations_is_an_unknown_type_that_names_http() {
    let old = json!({"type": "integrations", "exports": ["orders"]});
    let err = OrgDocument::from_authored(&http_doc(old)).expect_err("integrations is retired");
    let text = err.to_string();
    assert!(text.contains("unknown variant `integrations`"), "{text}");
    assert!(text.contains("`webhook`"), "{text}");
}

#[test]
fn http_fields_object_parses_and_other_shapes_are_refused() {
    let with = http_fields(json!({"to": "{{order_id}}"}));
    let doc = OrgDocument::from_authored(&http_doc(with)).expect("fields object");
    match &doc.sinks["warehouse"].params {
        SinkParams::Webhook { fields } => {
            let fields = fields.as_ref().expect("fields kept");
            assert_eq!(fields.columns(), BTreeSet::from(["order_id"]));
            assert_eq!(
                serde_json::to_value(fields).unwrap(),
                json!({"to": "{{order_id}}"})
            );
        }
        _ => panic!("expected webhook params"),
    }

    let without = json!({"type":"webhook", "exports": ["orders"]});
    let doc = OrgDocument::from_authored(&http_doc(without)).expect("no fields");
    assert_eq!(
        doc.sinks["warehouse"].params,
        SinkParams::Webhook { fields: None }
    );

    for refused in [
        json!({"type":"webhook", "exports": ["orders"], "fields": "x"}),
        json!({"type":"webhook", "exports": ["orders"], "fields": {}, "foo": 1}),
        json!({"type":"webhook", "exports": ["orders"], "foo": 1}),
    ] {
        let err = OrgDocument::from_authored(&http_doc(refused)).expect_err("refused");
        assert!(err.to_string().contains("webhook"), "{err}");
    }

    let mut pg = pg_export();
    pg["fields"] = json!({"a": 1});
    OrgDocument::from_authored(&http_doc(pg)).expect_err("postgres takes no fields");
}

#[test]
fn http_fields_size_cap_is_the_compact_json_bytes() {
    // `{"a":"` + n + `"}` is 8 + n bytes.
    for (fill, accepted) in [(FIELDS_MAX_BYTES - 8, true), (FIELDS_MAX_BYTES - 7, false)] {
        let sink = http_fields(json!({"a": "x".repeat(fill)}));
        let result = OrgDocument::from_authored(&http_doc(sink));
        if accepted {
            result.expect("exactly at the cap");
            continue;
        }
        match result.expect_err("one byte over") {
            OrgError::WebhookFields { sink, field, .. } => {
                assert_eq!((sink.as_str(), field.as_str()), ("warehouse", "fields"));
            }
            other => panic!("{other}"),
        }
    }
}

#[test]
fn http_fields_secret_keys_are_refused_at_any_depth_and_case() {
    assert_eq!(SECRET_KEYS.len(), 9);
    for key in SECRET_KEYS {
        let mixed = format!("{}{}", key[..1].to_uppercase(), &key[1..]);
        let sink = http_fields(json!({"a": {"b": [{mixed.clone(): "x"}]}}));
        match OrgDocument::from_authored(&http_doc(sink)).expect_err(key) {
            OrgError::WebhookFields { sink, field, .. } => {
                assert_eq!(sink, "warehouse");
                assert!(field.ends_with(&mixed), "{field}");
            }
            other => panic!("{other}"),
        }
    }

    let controls = http_fields(json!({"tokenizer": "x", "note": "password"}));
    OrgDocument::from_authored(&http_doc(controls)).expect("near-misses and values are fine");
}

#[test]
fn http_fields_bad_reference_grammar_is_refused_naming_the_field() {
    for bad in [
        "{{", "a {{b", "{{}}", "{{ a }}", "{{a b}}", "{{1a}}", "{{a-b}}",
    ] {
        let sink = http_fields(json!({"body": {"x": [bad]}}));
        match OrgDocument::from_authored(&http_doc(sink)).expect_err(bad) {
            OrgError::WebhookFields { sink, field, .. } => {
                assert_eq!(sink, "warehouse");
                assert_eq!(field, "fields.body.x.0", "{bad}");
            }
            other => panic!("{bad}: {other}"),
        }
    }
    OrgDocument::from_authored(&http_doc(http_fields(json!({"a": "}} {{b}} }}"}))))
        .expect("stray closers are text");
}

fn fields_of(raw: Value) -> Fields {
    Fields::parse(raw.as_object().unwrap()).expect("parses")
}

fn fill_with(fields: &Fields, row: &Value) -> Value {
    fields.fill(|column| row.get(column))
}

#[test]
fn fields_fill_exact_reference_keeps_the_json_type() {
    let fields = fields_of(json!({"n": "{{n}}", "t": "{{t}}", "z": "{{z}}", "gone": "{{gone}}"}));
    let row = json!({"n": 7, "t": "hi", "z": null});
    assert_eq!(
        fill_with(&fields, &row),
        json!({"n": 7, "t": "hi", "z": null, "gone": null})
    );
}

#[test]
fn fields_fill_text_references_use_the_text_form_and_null_is_empty() {
    let fields = fields_of(json!({"s": "n={{n}} t={{t}} z=[{{z}}] g=[{{gone}}] b={{b}}"}));
    let row = json!({"n": 7, "t": "hi", "z": null, "b": [1, "x"]});
    assert_eq!(
        fill_with(&fields, &row),
        json!({"s": "n=7 t=hi z=[] g=[] b=[1,\"x\"]"})
    );
}

#[test]
fn fields_fill_html_escapes_every_cell_even_one_exact_reference() {
    let fields = fields_of(json!({
        "h": {"html": "<p>{{name}}</p>"},
        "one": {"html": "{{name}}"},
        "num": {"html": "{{n}}"},
        "nul": {"html": "[{{z}}]"},
        "plain": "{{name}}"
    }));
    let row = json!({"name": "<b>&\"'x", "n": 3, "z": null});
    assert_eq!(
        fill_with(&fields, &row),
        json!({
            "h": {"html": "<p>&lt;b&gt;&amp;&quot;&#39;x</p>"},
            "one": {"html": "&lt;b&gt;&amp;&quot;&#39;x"},
            "num": {"html": "3"},
            "nul": {"html": "[]"},
            "plain": "<b>&\"'x"
        })
    );
}

#[test]
fn fields_fill_copies_constants_and_walks_nested_values() {
    let fields = fields_of(json!({
        "k": 1, "b": true, "z": null, "plain": "text",
        "list": ["{{a}}", 2, {"deep": "x{{a}}"}],
        "not_html": {"html": 1, "other": "{{a}}"}
    }));
    let row = json!({"a": 5});
    assert_eq!(
        fill_with(&fields, &row),
        json!({
            "k": 1, "b": true, "z": null, "plain": "text",
            "list": [5, 2, {"deep": "x5"}],
            "not_html": {"html": 1, "other": 5}
        })
    );
}

#[test]
fn fields_fill_columns_lists_every_reference_once() {
    let fields = fields_of(json!({
        "a": "{{x}} {{y}}", "b": ["{{x}}", {"html": "{{z}}"}], "c": "none"
    }));
    assert_eq!(fields.columns(), BTreeSet::from(["x", "y", "z"]));
}

#[test]
fn fields_fill_round_trips_through_serde_and_refuses_secrets_on_decode() {
    let fields = fields_of(json!({"a": "{{x}}"}));
    let text = serde_json::to_string(&fields).unwrap();
    assert_eq!(text, r#"{"a":"{{x}}"}"#);
    let back: Fields = serde_json::from_str(&text).unwrap();
    assert_eq!(back, fields);
    serde_json::from_str::<Fields>(r#"{"password":"x"}"#).expect_err("secret refused");
}

#[test]
fn delivery_names_are_ordinary_labels() {
    use crate::names::{TableLabel, is_reserved_table_label};
    for name in ["egress_deliveries", "egress_approvals"] {
        assert!(
            !is_reserved_table_label(&TableLabel::parse(name).unwrap()),
            "{name}"
        );
    }
}

fn indexed_table(indexes: Value) -> Value {
    json!({
        "kind": "operational",
        "key": ["seq"],
        "columns": [
            {"name": "seq", "type": "bigint", "nullable": false},
            {"name": "open", "type": "boolean"},
            {"name": "status", "type": "text"},
            {"name": "n", "type": "integer"}
        ],
        "indexes": indexes
    })
}

#[test]
fn index_entry_decodes_columns_and_equality_filters() {
    for filter in [
        json!({}),
        json!({"open": true}),
        json!({"status": "received"}),
        json!({"n": 3}),
    ] {
        let entry = indexed_table(json!([{"columns": ["seq"], "where": filter}]));
        let doc = OrgDocument::from_authored(&tables_doc(entry))
            .unwrap_or_else(|err| panic!("{filter}: {err}"));
        assert_eq!(doc.tables["orders"].indexes.len(), 1, "{filter}");
        assert_eq!(doc.tables["orders"].indexes[0].columns, ["seq"]);
        assert_eq!(
            doc.tables["orders"].indexes[0].r#where.len(),
            filter.as_object().map_or(0, Map::len)
        );
    }
}

#[test]
fn index_entry_refuses_what_provisioning_cannot_build() {
    let bad = [
        json!([{"columns": ["nope"]}]),
        json!([{"columns": ["seq"], "where": {"nope": true}}]),
        json!([{"columns": ["seq"], "where": {"n": 1.5}}]),
        json!([{"columns": ["seq"], "where": {"n": null}}]),
        json!([{"columns": ["seq"], "where": {"n": {}}}]),
        json!([{"columns": ["seq"], "where": {"n": [1]}}]),
        json!([{"columns": ["seq"], "extra": 1}]),
        json!([{"columns": []}]),
    ];
    for indexes in bad {
        let err = OrgDocument::from_authored(&tables_doc(indexed_table(indexes.clone())))
            .expect_err(&indexes.to_string());
        let shown = err.to_string();
        assert!(
            shown.contains("orders") || shown.contains("unknown field"),
            "{indexes}: {shown}"
        );
    }
}

#[test]
fn index_entry_names_the_table_in_a_refusal() {
    let err =
        OrgDocument::from_authored(&tables_doc(indexed_table(json!([{"columns": ["nope"]}]))))
            .expect_err("undeclared column");

    assert!(
        matches!(&err, OrgError::IndexInvalid { table, .. } if table == "orders"),
        "{err}"
    );
}

#[test]
fn index_entry_is_refused_on_a_lake_table() {
    let mut lake = lake_append(None);
    lake["indexes"] = json!([{"columns": ["id"]}]);

    let err = OrgDocument::from_authored(&tables_doc(lake)).expect_err("lake index");

    assert!(matches!(err, OrgError::IndexInvalid { .. }), "{err}");
}

#[test]
fn index_entry_is_omitted_when_a_table_declares_none() {
    let doc = OrgDocument::from_authored(&tables_doc(valid_table())).expect("tables");

    let written = serde_json::to_value(&doc.tables["orders"]).expect("serialize");

    assert!(written.get("indexes").is_none(), "{written}");
}

fn dataset_refusal(written: &str) -> String {
    match names::Dataset::parse(written) {
        Err(OrgError::InvalidDatasetName { dataset }) => dataset,
        other => panic!("{written:?}: {other:?}"),
    }
}

#[test]
fn dataset_parse_accepts_the_id_alphabet() {
    let longest = "a".repeat(128);
    for written in ["default", "sales", "a_b-1", longest.as_str()] {
        let parsed = names::Dataset::parse(written).expect(written);
        assert_eq!(parsed.as_str(), written);
    }
    assert_eq!(names::Dataset::default_dataset().as_str(), "default");
}

#[test]
fn dataset_parse_refuses_outside_the_id_alphabet() {
    let too_long = "a".repeat(129);
    for written in ["", too_long.as_str(), "a b", "a.b", "é"] {
        assert_eq!(dataset_refusal(written), written);
    }
}

#[test]
fn dataset_parse_keeps_case() {
    let upper = names::Dataset::parse("Sales").expect("Sales");
    let lower = names::Dataset::parse("sales").expect("sales");
    assert_eq!(upper.as_str(), "Sales");
    assert_ne!(upper, lower);
}

fn entry_of(fields: Value) -> String {
    let mut entry = valid_table();
    for (field, value) in fields.as_object().expect("fields") {
        entry[field] = value.clone();
    }
    tables_doc(entry)
}

#[test]
fn dataset_field_is_read() {
    let doc = OrgDocument::from_authored(&entry_of(json!({"dataset": "Sales"}))).expect("dataset");
    let entry = &doc.tables["orders"];
    assert_eq!(entry.dataset_or_default().as_str(), "Sales");
    assert_eq!(entry.schema, None);
}

#[test]
fn dataset_old_spelling_is_read_and_marked() {
    let doc = OrgDocument::from_authored(&entry_of(json!({"schema": "sales"}))).expect("schema");
    let entry = &doc.tables["orders"];
    assert_eq!(entry.dataset_or_default().as_str(), "sales");
    assert_eq!(entry.dataset, None);
    assert!(
        entry.schema.is_some(),
        "the old spelling is kept to warn on"
    );
}

#[test]
fn dataset_absent_reads_default() {
    let doc = OrgDocument::from_authored(&tables_doc(valid_table())).expect("neither");
    let entry = &doc.tables["orders"];
    assert_eq!((&entry.dataset, &entry.schema), (&None, &None));
    assert_eq!(entry.dataset_or_default().as_str(), "default");
}

#[test]
fn dataset_spelled_twice_is_refused_even_when_equal() {
    for fields in [
        json!({"dataset": "a", "schema": "a"}),
        json!({"dataset": "a", "schema": "b"}),
    ] {
        let err = OrgDocument::from_authored(&entry_of(fields.clone())).expect_err("both");
        assert!(
            matches!(&err, OrgError::DatasetSpelledTwice { table } if table == "orders"),
            "{fields}: {err}"
        );
    }
}

#[test]
fn dataset_empty_is_refused_by_validate_tables_in_either_spelling() {
    for field in ["dataset", "schema"] {
        let json = entry_of(json!({field: ""}));
        let doc = OrgDocument::parse_authored(&json).expect("decode keeps the written name");
        let err = doc.validate().expect_err("empty dataset");
        assert!(
            matches!(&err, OrgError::InvalidDataset { table, dataset } if table == "orders" && dataset.is_empty()),
            "{field}: {err}"
        );
    }
}

#[test]
fn dataset_serializes_and_schema_never_does() {
    for (fields, want) in [
        (json!({"dataset": "sales"}), Some("sales")),
        (json!({"schema": "sales"}), None),
    ] {
        let doc = OrgDocument::from_authored(&entry_of(fields.clone())).expect("decode");
        let written = serde_json::to_value(&doc.tables["orders"]).expect("serialize");
        assert!(written.get("schema").is_none(), "{fields}: {written}");
        assert_eq!(
            written.get("dataset").and_then(Value::as_str),
            want,
            "{fields}"
        );
    }
}

#[test]
fn dataset_beside_an_unknown_field_is_still_refused() {
    for field in ["dataset", "schema"] {
        let err = OrgDocument::from_authored(&entry_of(json!({field: "sales", "owner": "ana"})))
            .expect_err("unknown field");
        assert!(matches!(err, OrgError::Json(_)), "{field}: {err}");
        assert!(err.to_string().contains("unknown field `owner`"), "{err}");
    }
}

#[test]
fn cdc_setting_decodes_and_defaults_off() {
    for (text, want) in [
        (r#"{}"#, false),
        (r#"{"settings":{}}"#, false),
        (r#"{"settings":{"cdc":false}}"#, false),
        (r#"{"settings":{"cdc":true}}"#, true),
    ] {
        let doc = OrgDocument::parse_authored(text).expect(text);
        assert_eq!(doc.cdc(), want, "{text}");
    }
    for text in [
        r#"{"cdc":true}"#,
        r#"{"settings":{"cdc":"on"}}"#,
        r#"{"settings":{"cdc":true,"x":1}}"#,
        r#"{"settings":null}"#,
    ] {
        assert!(OrgDocument::parse_authored(text).is_err(), "{text}");
    }
}

#[test]
fn origin_is_read_and_written_back() {
    let origin = json!({"source": "abc12345", "creator": "agent:bea-bot"});
    let doc =
        OrgDocument::from_authored(&entry_of(json!({ "origin": origin.clone() }))).expect("origin");
    let entry = &doc.tables["orders"];
    assert_eq!(
        entry.origin,
        Some(TableOrigin {
            source: "abc12345".to_owned(),
            creator: "agent:bea-bot".to_owned(),
            key: None,
        })
    );
    let written = serde_json::to_value(entry).expect("serialize");
    assert_eq!(written["origin"], origin);
    let plain = OrgDocument::from_authored(&entry_of(json!({}))).expect("plain");
    let written = serde_json::to_value(&plain.tables["orders"]).expect("serialize");
    assert!(written.get("origin").is_none(), "{written}");
}

#[test]
fn p1310_origin_carries_a_service_creator_and_its_key() {
    let key = "0b6f2b1e-9d0a-4c7e-8f00-1a2b3c4d5e6f";
    for origin in [
        json!({"source": "abc12345", "creator": "service:relay", "key": key}),
        // A secret with no id names no key.
        json!({"source": "abc12345", "creator": "service:relay"}),
    ] {
        let doc = OrgDocument::from_authored(&entry_of(json!({ "origin": origin.clone() })))
            .expect("origin");
        let written = serde_json::to_value(&doc.tables["orders"]).expect("serialize");
        assert_eq!(written["origin"], origin);
    }
    for (creator, key) in [
        ("user:ana", key),
        ("agent:bea-bot", key),
        ("service:relay", "not-a-key"),
        ("service:relay", "0B6F2B1E-9D0A-4C7E-8F00-1A2B3C4D5E6F"),
    ] {
        let fields = json!({"origin": {"source": "abc12345", "creator": creator, "key": key}});
        let err = OrgDocument::from_authored(&entry_of(fields)).expect_err(creator);
        assert!(
            matches!(&err, OrgError::InvalidOrigin { table, .. } if table == "orders"),
            "{creator} {key}: {err}"
        );
    }
}

#[test]
fn origin_with_a_bad_source_or_creator_is_invalid_origin() {
    let long = "a".repeat(33);
    let long_id = format!("user:{}", "a".repeat(129));
    for (source, creator) in [
        ("abc1234", "user:ana"),
        (long.as_str(), "user:ana"),
        ("ABC12345", "user:ana"),
        ("abc-1234", "user:ana"),
        ("abc12345", "service:src-abc12345"),
        ("abc12345", "service:"),
        ("abc12345", "service:a b"),
        ("abc12345", "group:ops"),
        ("abc12345", "user:"),
        ("abc12345", "ana"),
        ("abc12345", "agent:a b"),
        ("abc12345", long_id.as_str()),
    ] {
        let fields = json!({"origin": {"source": source, "creator": creator}});
        let err = OrgDocument::from_authored(&entry_of(fields)).expect_err(creator);
        assert!(
            matches!(&err, OrgError::InvalidOrigin { table, .. } if table == "orders"),
            "{source} {creator}: {err}"
        );
    }
    for fields in [
        json!({"origin": {"source": "abc12345"}}),
        json!({"origin": {"source": "abc12345", "creator": "user:ana", "x": 1}}),
    ] {
        let err = OrgDocument::from_authored(&entry_of(fields.clone())).expect_err("shape");
        assert!(matches!(err, OrgError::Json(_)), "{fields}: {err}");
    }
}

#[test]
fn an_empty_document_decodes() {
    let doc = OrgDocument::from_authored("{}").expect("the document `CreateOrg` applies");
    doc.validate_structure().expect("structure");
}

#[test]
fn the_batch_key_is_refused_beside_an_accepted_document() {
    OrgDocument::from_authored(DEMO_JSON).expect("accepted");
    for batch in [json!({"workflows": []}), json!(null)] {
        let mut value: Value = serde_json::from_str(DEMO_JSON).unwrap();
        value["batch"] = batch;
        let err = OrgDocument::from_authored(&value.to_string()).expect_err("batch");
        assert!(
            matches!(err, OrgError::RetiredKey { key: "batch", .. }),
            "{err}"
        );
        assert!(err.to_string().contains("materialized_views"), "{err}");
    }
}

#[test]
fn a_stream_query_table_is_refused_beside_an_accepted_parse_table() {
    let doc = |table: Value| {
        json!({
            "sources": {"s": {"type": "kafka", "streams": [{"name": "a"}]}},
            "stream": {"workflows": [{"name": "w", "tables": [table]}]}
        })
        .to_string()
    };
    OrgDocument::from_authored(&doc(json!({
        "name": "t", "operation": "parse", "from": "s_a", "parse_model": {"fields": []}
    })))
    .expect("a parse table is accepted");

    let err = OrgDocument::from_authored(&doc(json!({"name": "t", "query": "SELECT 1"})))
        .expect_err("a query table");

    assert!(
        matches!(
            err,
            OrgError::RetiredKey {
                key: "stream.workflows[].tables[].query",
                ..
            }
        ),
        "{err}"
    );
    assert!(err.to_string().contains("materialized_views"), "{err}");
}

/// Two schedules, the later name first.
fn scheduled() -> Value {
    json!({"schedules": [
        {"name": "nightly", "every": "1d", "offset": "3h",
         "call": {"function": "close_stale", "args": {"older_than_days": 30}}},
        {"name": "hourly", "every": "1h", "call": {"function": "sweep"}}
    ]})
}

#[test]
fn schedule_doc_work_is_in_name_order_and_survives_its_stored_text() {
    let doc = OrgDocument::from_authored(&scheduled().to_string()).expect("schedules");

    let work = doc.batch_work();

    let text = serde_json::to_value(&work).expect("work");
    assert_eq!(
        text,
        json!([
            {"kind": "schedule", "name": "hourly", "every": "1h",
             "call": {"function": "sweep", "args": {}}},
            {"kind": "schedule", "name": "nightly", "every": "1d", "offset": "3h",
             "call": {"function": "close_stale", "args": {"older_than_days": 30}}}
        ])
    );
    assert_eq!(
        serde_json::from_value::<Vec<BatchWork>>(text).expect("stored work"),
        work
    );
}

#[test]
fn schedule_doc_refuses_a_key_a_principal_or_any_unknown_field() {
    for field in ["key", "principal", "runtime"] {
        for at in ["/schedules/0", "/schedules/0/call"] {
            let mut doc = scheduled();
            doc.pointer_mut(at)
                .and_then(Value::as_object_mut)
                .expect("object")
                .insert(field.to_owned(), json!("sk_live"));

            let err = OrgDocument::from_authored(&doc.to_string()).expect_err("unknown field");

            assert!(
                err.to_string()
                    .contains(&format!("unknown field `{field}`")),
                "{at}: {err}"
            );
        }
    }
}

#[test]
fn schedule_doc_refuses_a_duplicate_or_a_quoted_name() {
    for (name, refused) in [
        ("nightly", "duplicate schedule name `nightly`"),
        ("a'b", "is not a plain identifier"),
    ] {
        let mut doc = scheduled();
        doc["schedules"][1]["name"] = json!(name);
        let text = doc.to_string();

        for err in [
            OrgDocument::from_authored(&text).expect_err("apply path"),
            parse_then_structure(&text).expect_err("structure path"),
        ] {
            assert!(err.to_string().contains(refused), "{name}: {err}");
        }
    }
}

#[test]
fn schedule_doc_empty_document_still_decodes() {
    let doc = OrgDocument::from_authored("{}").expect("{}");

    assert!(doc.schedules.is_empty());
    assert!(doc.batch_work().is_empty());
}

#[test]
fn view_decl_and_pipeline_decode_with_exactly_one_trigger() {
    let view: MaterializedView = serde_json::from_value(json!({
        "name": "clicks_per_day",
        "columns": [{ "name": "clicks", "type": "bigint" }],
        "query": "select count(*) as clicks from clicks",
    }))
    .expect("view");
    assert_eq!(view.columns[0].ty, ColumnType::Bigint);

    let pipeline = |refresh: Value| {
        serde_json::from_value::<Pipeline>(
            json!({ "name": "p", "views": ["clicks_per_day"], "refresh": refresh }),
        )
    };
    for accepted in [
        json!({ "every": "1h" }),
        json!({ "every": "1d", "offset": "1h" }),
        json!({ "on_change": ["clicks"] }),
    ] {
        let decoded = pipeline(accepted.clone()).expect("one trigger");
        assert_eq!(
            serde_json::to_value(&decoded.refresh).expect("refresh"),
            accepted
        );
    }
    for refused in [
        json!({}),
        json!({ "every": "1h", "on_change": ["clicks"] }),
        json!({ "every": "1h", "args": {} }),
        json!({ "on_change": ["clicks"], "offset": "1h" }),
    ] {
        assert!(pipeline(refused.clone()).is_err(), "{refused}");
    }
}

#[test]
fn view_decl_and_pipeline_refuse_an_unknown_field() {
    let view = json!({ "name": "v", "columns": [], "query": "select 1", "key": ["a"] });
    assert!(serde_json::from_value::<MaterializedView>(view).is_err());
    let pipeline =
        json!({ "name": "p", "views": ["v"], "refresh": { "every": "1h" }, "needs": ["q"] });
    assert!(serde_json::from_value::<Pipeline>(pipeline).is_err());
}

/// Two pipelines: one on a clock with two views, one on a change.
fn piped() -> Value {
    let view = |name: &str, query: &str| json!({"name": name, "columns": [{"name": "n", "type": "bigint"}], "query": query});
    json!({
        "settings": {"cdc": true},
        "tables": {
            "clicks": {"kind": "lake", "write": "append_only",
                       "columns": [{"name": "n", "type": "bigint"}]},
            "users": {"kind": "operational", "key": ["n"],
                      "columns": [{"name": "n", "type": "bigint", "nullable": false}]}
        },
        "materialized_views": [
            view("top", "select n from per_day"),
            view("per_day", "select n from clicks"),
            view("people", "select n from users")
        ],
        "pipelines": [
            {"name": "stats", "views": ["top", "per_day"], "refresh": {"every": "1h"}},
            {"name": "people_live", "views": ["people"],
             "refresh": {"on_change": ["users", "clicks"]}}
        ]
    })
}

/// Both admission paths, which must agree.
fn refused_both(doc: &Value) -> [OrgError; 2] {
    let text = doc.to_string();
    [
        OrgDocument::from_authored(&text).expect_err("apply path"),
        parse_then_structure(&text).expect_err("structure path"),
    ]
}

#[test]
fn pipeline_document_is_accepted_and_its_work_holds_each_view_once() {
    let text = piped().to_string();
    let doc = OrgDocument::from_authored(&text).expect("apply path");
    parse_then_structure(&text).expect("structure path");

    let work = doc.batch_work();

    let shape: Vec<(&str, Vec<&str>)> = work
        .iter()
        .map(|work| match work {
            BatchWork::Pipeline { name, views, .. } => (
                name.as_str(),
                views.iter().map(|view| view.name.as_str()).collect(),
            ),
            BatchWork::Schedule(schedule) => (schedule.name.as_str(), Vec::new()),
        })
        .collect();
    assert_eq!(
        shape,
        [
            ("people_live", vec!["people"]),
            ("stats", vec!["per_day", "top"])
        ]
    );
    let stored = serde_json::to_string(&work).expect("work");
    assert_eq!(
        serde_json::from_str::<Vec<BatchWork>>(&stored).expect("stored work"),
        work
    );
}

#[test]
fn pipeline_each_refusal_of_the_document_names_its_rule() {
    type Break = fn(&mut Value);
    let cases: [(&str, Break, &str); 19] = [
        (
            "view name",
            |d| d["materialized_views"][0]["name"] = json!("runs"),
            "is not a table name",
        ),
        (
            "pipeline name",
            |d| d["pipelines"][0]["name"] = json!("a'b"),
            "is not a plain identifier",
        ),
        (
            "duplicate view",
            |d| d["materialized_views"][1]["name"] = json!("Top"),
            "duplicate materialized view name `Top`",
        ),
        (
            "duplicate pipeline",
            |d| d["pipelines"][1]["name"] = json!("stats"),
            "duplicate pipeline name `stats`",
        ),
        (
            "no columns",
            |d| d["materialized_views"][0]["columns"] = json!([]),
            "columns must not be empty",
        ),
        (
            "column type",
            |d| d["materialized_views"][0]["columns"][0]["type"] = json!("jsonb"),
            "not supported on materialized view tables",
        ),
        (
            "view in no pipeline",
            |d| d["pipelines"][0]["views"] = json!(["per_day"]),
            "`top` is in no pipeline",
        ),
        (
            "view in two pipelines",
            |d| d["pipelines"][1]["views"] = json!(["people", "top"]),
            "`top` is listed twice",
        ),
        (
            "unknown view",
            |d| d["pipelines"][1]["views"] = json!(["people", "gone"]),
            "`gone` is not a materialized view",
        ),
        (
            "empty pipeline",
            |d| d["pipelines"][1]["views"] = json!([]),
            "views must not be empty",
        ),
        (
            "on_change empty",
            |d| d["pipelines"][1]["refresh"]["on_change"] = json!([]),
            "on_change must name a table",
        ),
        (
            "on_change view",
            |d| d["pipelines"][1]["refresh"]["on_change"] = json!(["top"]),
            "cannot watch the view `top`",
        ),
        (
            "on_change unknown",
            |d| d["pipelines"][1]["refresh"]["on_change"] = json!(["gone"]),
            "is not under `tables`",
        ),
        (
            "on_change cdc off",
            |d| d["settings"]["cdc"] = json!(false),
            "needs `settings.cdc: true`",
        ),
        (
            "exported view",
            |d| {
                d["sinks"] = json!({"w": {"type": "postgresql", "host": "h", "user": "u",
                    "password": "s", "database": "d", "exports": ["per_day"]}});
            },
            "cannot be exported",
        ),
        (
            "view named as a table",
            |d| d["materialized_views"][0]["name"] = json!("Clicks"),
            "declared in two sections",
        ),
        (
            "batch",
            |d| d["batch"] = json!({"workflows": []}),
            "materialized_views",
        ),
        (
            "stream query table",
            |d| {
                d["sources"] = json!({"s": {"type": "kafka", "streams": [{"name": "a"}]}});
                d["stream"] =
                    json!({"workflows": [{"name": "w", "tables": [{"name": "q", "query": "x"}]}]});
            },
            "declare the query in `materialized_views`",
        ),
        (
            "unknown trigger",
            |d| d["pipelines"][0]["refresh"] = json!({}),
            "did not match",
        ),
    ];
    for (name, breaks, refused) in cases {
        let mut doc = piped();
        breaks(&mut doc);
        let text = doc.to_string();

        let errors = match OrgDocument::parse_authored(&text) {
            // Refused at decode, which both paths run.
            Err(error) => vec![error],
            Ok(_) => refused_both(&doc).into(),
        };

        for error in errors {
            assert!(error.to_string().contains(refused), "{name}: {error}");
        }
    }
}

#[test]
fn p1311_a_sender_waits_for_twice_the_limit_plus_a_minute() {
    let secs = std::time::Duration::from_secs;
    assert_eq!(deploy_wait(secs(60)), secs(180));
    assert_eq!(deploy_wait(secs(3600)), secs(7260));
}

#[test]
fn traces_setting_is_on_only_when_the_section_is_present() {
    let parse = |settings: &str| {
        let json = wrap_sources(r#"{"s": {"type": "kafka", "streams": [{"name": "a"}]}}"#);
        let mut doc: Value = serde_json::from_str(&json).expect("json");
        doc["settings"] = serde_json::from_str(settings).expect("settings");
        OrgDocument::from_authored(&doc.to_string())
    };
    let traces = |settings| parse(settings).expect("parses").settings.traces;

    assert_eq!(traces(r#"{"traces": {}}"#), Some(Traces {}));
    assert_eq!(traces("{}"), None);
    let err = parse(r#"{"traces": {"retention_days": 30}}"#).expect_err("unknown field");
    assert!(err.to_string().contains("retention_days"), "{err}");
}

// --- synced tables (P12.48 ST1, ST11) ----------------------------------------

use ColumnOwner::{Own, Pipeline as Piped};

/// One table `scores` over the view `scored`, which returns `id`, `score` and `tier`. The
/// table has one own column, `note`.
fn synced_doc() -> Value {
    let column = |name: &str, ty: &str| json!({"name": name, "type": ty});
    json!({
        "tables": {"scores": {"kind": "operational", "from": "scored", "key": ["id"],
                              "columns": [column("note", "text")]}},
        "materialized_views": [{"name": "scored", "query": "select 1", "columns": [
            column("id", "bigint"), column("score", "double precision"), column("tier", "text")
        ]}],
        "pipelines": [{"name": "p", "views": ["scored"], "refresh": {"every": "1h"}}]
    })
}

fn column(name: &str, ty: ColumnType, nullable: bool) -> ColumnEntry {
    ColumnEntry {
        name: name.to_owned(),
        ty,
        nullable,
    }
}

/// What exists of `scores`. `relation` is every column name unless a test takes one out.
fn stored(columns: &[(&str, ColumnType)], owners: &[(&str, ColumnOwner)]) -> StoredTable {
    StoredTable {
        columns: columns
            .iter()
            .map(|(name, ty)| column(name, *ty, *name != "id"))
            .collect(),
        relation: columns.iter().map(|(name, _)| (*name).to_owned()).collect(),
        owners: owners
            .iter()
            .map(|(name, owner)| ((*name).to_owned(), *owner))
            .collect(),
    }
}

const STORED: [(&str, ColumnType); 4] = [
    ("id", ColumnType::Bigint),
    ("note", ColumnType::Text),
    ("score", ColumnType::DoublePrecision),
    ("tier", ColumnType::Text),
];

/// `scores` as a finished apply leaves it.
fn live() -> StoredTable {
    stored(
        &STORED,
        &[
            ("id", Piped),
            ("note", Own),
            ("score", Piped),
            ("tier", Piped),
        ],
    )
}

/// `scores` without a `live` row: a plain table, or an apply that stopped.
fn unowned() -> StoredTable {
    stored(&STORED, &[])
}

fn resolve_scores(doc: &Value, exists: Option<StoredTable>) -> Result<Resolved, SyncedRefusal> {
    let doc = OrgDocument::from_authored(&doc.to_string()).expect("document");
    let stored = exists
        .map(|table| ("scores".to_owned(), table))
        .into_iter()
        .collect();
    resolve(&doc, &stored)
}

/// The shape of `scores`, after a resolve that must pass.
fn shape(doc: &Value, exists: Option<StoredTable>) -> SyncedTable {
    let mut resolved = resolve_scores(doc, exists).expect("resolves");
    resolved.synced.pop().expect("a synced table")
}

fn refusal(doc: &Value, exists: Option<StoredTable>) -> SyncedRefusal {
    resolve_scores(doc, exists).expect_err("refused")
}

fn resolved_names(doc: &Value, exists: Option<StoredTable>) -> Vec<String> {
    let resolved = resolve_scores(doc, exists).expect("resolves");
    let columns = &resolved.document.tables["scores"].columns;
    columns.iter().map(|column| column.name.clone()).collect()
}

/// `synced_doc` with `edit` applied to it.
fn edited(edit: impl FnOnce(&mut Value)) -> Value {
    let mut doc = synced_doc();
    edit(&mut doc);
    doc
}

/// Adds a column to the list of the table or of the view.
fn push(list: &mut Value, name: &str, ty: &str) {
    list.as_array_mut()
        .expect("columns")
        .push(json!({"name": name, "type": ty}));
}

fn table_columns(doc: &mut Value) -> &mut Value {
    &mut doc["tables"]["scores"]["columns"]
}

fn view_columns(doc: &mut Value) -> &mut Value {
    &mut doc["materialized_views"][0]["columns"]
}

/// The view no longer returns `score`.
fn without_score(doc: &mut Value) {
    view_columns(doc).as_array_mut().expect("columns").remove(1);
}

#[test]
fn synced_doc_a_new_table_takes_the_view_columns_then_its_own() {
    let resolved = resolve_scores(&synced_doc(), None).expect("resolves");

    assert_eq!(
        resolved.document.tables["scores"].columns,
        [
            column("id", ColumnType::Bigint, false),
            column("score", ColumnType::DoublePrecision, true),
            column("tier", ColumnType::Text, true),
            column("note", ColumnType::Text, true),
        ]
    );
    let names = |names: &[&str]| {
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        resolved.synced,
        [SyncedTable {
            table: "scores".to_owned(),
            view: "scored".to_owned(),
            key: names(&["id"]),
            refreshed: names(&["id", "score", "tier"]),
            stopped: Vec::new(),
            own: names(&["note"]),
            move_edits: BTreeMap::new(),
        }]
    );
}

#[test]
fn synced_doc_resolved_columns_are_stored_then_new_view_then_new_own() {
    let doc = edited(|doc| {
        without_score(doc);
        push(view_columns(doc), "rank", "integer");
        push(table_columns(doc), "seen", "boolean");
    });

    assert_eq!(
        resolved_names(&doc, Some(live())),
        ["id", "note", "score", "tier", "rank", "seen"]
    );
    let table = shape(&doc, Some(live()));
    assert_eq!(table.refreshed, ["id", "tier", "rank"]);
    assert_eq!(table.stopped, ["score"]);
    assert_eq!(table.own, ["note", "seen"]);
}

#[test]
fn synced_doc_a_table_without_from_is_left_as_written() {
    let doc = edited(|doc| {
        doc["tables"]["plain"] = json!({"kind": "operational", "key": [],
            "columns": [{"name": "n", "type": "bigint"}]});
    });
    let authored = OrgDocument::from_authored(&doc.to_string()).expect("document");

    let resolved = resolve_scores(&doc, None).expect("resolves");

    assert_eq!(resolved.document.tables["plain"], authored.tables["plain"]);
    assert_eq!(resolved.synced.len(), 1);
}

#[test]
fn synced_doc_refuses_from_that_names_no_view() {
    let doc = edited(|doc| doc["tables"]["scores"]["from"] = json!("gone"));

    let error = refusal(&doc, None);

    assert!(
        matches!(&error, SyncedRefusal::UnknownView { table, view }
            if table == "scores" && view == "gone"),
        "{error}"
    );
}

#[test]
fn synced_doc_refuses_a_table_without_a_key() {
    let doc = edited(|doc| doc["tables"]["scores"]["key"] = json!([]));

    let error = refusal(&doc, None);

    assert!(matches!(error, SyncedRefusal::NoKey { .. }), "{error}");
}

#[test]
fn synced_doc_refuses_a_key_column_that_the_view_does_not_return() {
    let doc = edited(|doc| doc["tables"]["scores"]["key"] = json!(["id", "note"]));

    let error = refusal(&doc, None);

    assert!(
        matches!(&error, SyncedRefusal::KeyNotInView { column, .. } if column == "note"),
        "{error}"
    );
}

#[test]
fn synced_doc_refuses_not_null_outside_the_key() {
    let own = edited(|doc| table_columns(doc)[0]["nullable"] = json!(false));
    let error = refusal(&own, None);
    assert!(
        matches!(&error, SyncedRefusal::NotNull { column, .. } if column == "note"),
        "{error}"
    );

    // A plain table whose column is not null can never gain `from`.
    let mut plain = unowned();
    plain.columns[2].nullable = false;
    let error = refusal(&synced_doc(), Some(plain));
    assert!(
        matches!(&error, SyncedRefusal::NotNull { column, .. } if column == "score"),
        "{error}"
    );

    // A view column that says not null gives a nullable table column outside the key.
    let view = edited(|doc| view_columns(doc)[1]["nullable"] = json!(false));
    let resolved = resolve_scores(&view, None).expect("resolves");
    assert!(resolved.document.tables["scores"].columns[1].nullable);
}

#[test]
fn synced_doc_owner_of_a_live_row_stays() {
    shape(&synced_doc(), Some(live()));

    // An own column that the entry leaves out.
    let dropped = edited(|doc| *table_columns(doc) = json!([]));
    let error = refusal(&dropped, Some(live()));
    assert!(
        matches!(&error, SyncedRefusal::NoOwner { column, .. } if column == "note"),
        "{error}"
    );

    // An own column that the view returns, listed or not.
    let returned = edited(|doc| push(view_columns(doc), "note", "text"));
    let taken = edited(|doc| {
        push(view_columns(doc), "note", "text");
        *table_columns(doc) = json!([]);
    });
    for doc in [returned, taken] {
        let error = refusal(&doc, Some(live()));
        assert!(
            matches!(&error, SyncedRefusal::OwnerChanged { column, .. } if column == "note"),
            "{error}"
        );
    }

    // A pipeline column that the entry lists, returned or not.
    let listed = edited(|doc| push(table_columns(doc), "score", "double precision"));
    let listed_and_stopped = edited(|doc| {
        without_score(doc);
        push(table_columns(doc), "score", "double precision");
    });
    for doc in [listed, listed_and_stopped] {
        let error = refusal(&doc, Some(live()));
        assert!(
            matches!(&error, SyncedRefusal::OwnerChanged { column, .. } if column == "score"),
            "{error}"
        );
    }

    // One that the view stops returning stays the pipeline's.
    let table = shape(&edited(without_score), Some(live()));
    assert_eq!(table.stopped, ["score"]);
}

#[test]
fn synced_doc_owner_without_a_live_row_comes_from_the_document() {
    let table = shape(&synced_doc(), Some(unowned()));
    assert_eq!(table.refreshed, ["id", "score", "tier"]);
    assert_eq!(table.own, ["note"]);

    let neither = edited(without_score);
    let error = refusal(&neither, Some(unowned()));
    assert!(
        matches!(&error, SyncedRefusal::NoOwner { column, .. } if column == "score"),
        "{error}"
    );

    let both = edited(|doc| push(table_columns(doc), "score", "double precision"));
    let error = refusal(&both, Some(unowned()));
    assert!(
        matches!(&error, SyncedRefusal::TwoOwners { column, .. } if column == "score"),
        "{error}"
    );
    // A new table has the same rule.
    let error = refusal(&both, None);
    assert!(matches!(error, SyncedRefusal::TwoOwners { .. }), "{error}");
}

#[test]
fn synced_doc_owner_of_a_column_that_only_the_catalog_has() {
    let mut behind = unowned();
    behind.relation.remove("score");

    let table = shape(&edited(without_score), Some(behind.clone()));
    assert_eq!(table.stopped, ["score"], "it holds no value yet");

    let listed = edited(|doc| {
        without_score(doc);
        push(table_columns(doc), "score", "double precision");
    });
    assert_eq!(shape(&listed, Some(behind.clone())).own, ["note", "score"]);

    let both = edited(|doc| push(table_columns(doc), "score", "double precision"));
    let error = refusal(&both, Some(behind));
    assert!(matches!(error, SyncedRefusal::TwoOwners { .. }), "{error}");
}

#[test]
fn synced_doc_refuses_a_changed_type() {
    let view = edited(|doc| view_columns(doc)[2]["type"] = json!("varchar"));
    let own = edited(|doc| table_columns(doc)[0]["type"] = json!("varchar"));

    for (doc, changed) in [(view, "tier"), (own, "note")] {
        for exists in [live(), unowned()] {
            let error = refusal(&doc, Some(exists));
            assert!(
                matches!(&error, SyncedRefusal::ChangedType { column, .. } if column == changed),
                "{error}"
            );
        }
    }
    shape(&synced_doc(), Some(live()));
}

/// The view renames `score` to `risk`, and the table says `moves`.
fn renamed(moves: Value) -> Value {
    edited(|doc| {
        view_columns(doc)[1]["name"] = json!("risk");
        doc["tables"]["scores"]["moveEdits"] = moves;
    })
}

#[test]
fn synced_doc_move_edits_takes_a_stopped_column_to_a_refreshed_one() {
    let moves = json!({"score": "risk"});
    let expected = BTreeMap::from([("score".to_owned(), "risk".to_owned())]);

    let table = shape(&renamed(moves.clone()), Some(live()));
    assert_eq!(table.move_edits, expected);

    // A later deploy, with the new column stored too.
    let mut later = live();
    let risk = column("risk", ColumnType::DoublePrecision, true);
    later.columns.push(risk);
    later.relation.insert("risk".to_owned());
    later.owners.insert("risk".to_owned(), Piped);
    assert_eq!(shape(&renamed(moves), Some(later)).move_edits, expected);
}

#[test]
fn synced_doc_move_edits_of_a_column_that_the_table_never_had_moves_nothing() {
    let table = shape(&renamed(json!({"score": "risk"})), None);

    assert_eq!(table.move_edits, BTreeMap::new());
}

#[test]
fn synced_doc_move_edits_refuses_a_source_that_did_not_stop() {
    // It refreshes again, it is an own column, and it is the key.
    for source in ["score", "note", "id"] {
        let doc = edited(|doc| doc["tables"]["scores"]["moveEdits"] = json!({source: "tier"}));

        let error = refusal(&doc, Some(live()));

        assert!(
            matches!(&error, SyncedRefusal::MoveSource { column, .. } if column == source),
            "{error}"
        );
    }
}

#[test]
fn synced_doc_move_edits_refuses_a_target_that_does_not_refresh() {
    // Stopped itself, an own column, the key, and no column at all.
    for target in ["score", "note", "id", "gone"] {
        let error = refusal(&renamed(json!({"score": target})), Some(live()));

        assert!(
            matches!(&error, SyncedRefusal::MoveTarget { column, .. } if column == target),
            "{error}"
        );
    }
}

#[test]
fn synced_doc_move_edits_refuses_another_type() {
    let error = refusal(&renamed(json!({"score": "tier"})), Some(live()));

    assert!(matches!(error, SyncedRefusal::MoveType { .. }), "{error}");
}

#[test]
fn synced_doc_checks_the_key_and_indexes_on_the_full_list() {
    let indexed = edited(|doc| {
        doc["tables"]["scores"]["indexes"] = json!([{"columns": ["score", "note"]}]);
    });
    resolve_scores(&indexed, None).expect("an index on a view column");

    let unknown = edited(|doc| {
        doc["tables"]["scores"]["indexes"] = json!([{"columns": ["gone"]}]);
    });
    let error = refusal(&unknown, None);
    assert!(
        matches!(&error, SyncedRefusal::Entry(OrgError::IndexInvalid { .. })),
        "{error}"
    );

    let bytea_key = edited(|doc| view_columns(doc)[0]["type"] = json!("bytea"));
    let error = refusal(&bytea_key, None);
    assert!(
        matches!(&error, SyncedRefusal::Entry(OrgError::ByteaKey { .. })),
        "{error}"
    );

    let mut nullable_key = unowned();
    nullable_key.columns[0].nullable = true;
    let error = refusal(&synced_doc(), Some(nullable_key));
    assert!(
        matches!(&error, SyncedRefusal::Entry(OrgError::KeyColumns { .. })),
        "{error}"
    );
}

#[test]
fn synced_doc_decode_takes_from_on_an_operational_table_only() {
    let empty = edited(|doc| *table_columns(doc) = json!([]));
    OrgDocument::from_authored(&empty.to_string()).expect("no own column");

    let lake = edited(|doc| doc["tables"]["scores"]["kind"] = json!("lake"));
    let moves_alone = edited(|doc| {
        let table = doc["tables"]["scores"].as_object_mut().expect("table");
        table.remove("from");
        table.insert("key".to_owned(), json!([]));
        table.insert("moveEdits".to_owned(), json!({"a": "b"}));
    });
    let duplicate = edited(|doc| push(table_columns(doc), "note", "text"));
    for (doc, refused) in [
        (lake, "only an operational table takes `from`"),
        (moves_alone, "`moveEdits` needs `from`"),
        (duplicate, "duplicate column `note`"),
    ] {
        for error in refused_both(&doc) {
            assert!(error.to_string().contains(refused), "{error}");
        }
    }
}

/// PD4: what the releases before synced tables stored.
#[test]
fn synced_doc_declaration_without_a_synced_table_keeps_its_bytes() {
    let work = concat!(
        r#"[{"kind":"pipeline","name":"p","refresh":{"every":"1h"},"views":"#,
        r#"[{"name":"v","columns":[{"name":"n","type":"bigint","nullable":true}],"#,
        r#""query":"select n from clicks"}]}]"#
    );
    let table = concat!(
        r#"{"kind":"operational","key":["n"],"#,
        r#""columns":[{"name":"n","type":"bigint","nullable":false}]}"#
    );
    let doc: OrgDocument = serde_json::from_value(json!({
        "tables": {"t": serde_json::from_str::<Value>(table).expect("json")},
        "materialized_views": [{"name": "v", "columns": [{"name": "n", "type": "bigint"}],
                                "query": "select n from clicks"}],
        "pipelines": [{"name": "p", "views": ["v"], "refresh": {"every": "1h"}}]
    }))
    .expect("document");

    assert_eq!(
        serde_json::to_string(&doc.batch_work()).expect("work"),
        work
    );
    assert_eq!(
        serde_json::from_str::<Vec<BatchWork>>(work).expect("stored"),
        doc.batch_work()
    );
    assert_eq!(
        serde_json::to_string(&doc.tables["t"]).expect("entry"),
        table
    );

    let login = r#"{"user":"u","secret":"s"}"#;
    let input = format!(
        r#"{{"document":"d","work":{work},"sources":{{}},"writer":{login},"table_api":{login},"lake_writer_secret":null}}"#
    );
    let read: BatchInput = serde_json::from_str(&input).expect("stored input");
    assert_eq!(serde_json::to_string(&read).expect("input"), input);
}

#[test]
fn synced_doc_work_and_targets_round_trip() {
    let mut work = OrgDocument::from_authored(&synced_doc().to_string())
        .expect("document")
        .batch_work();
    let Some(BatchWork::Pipeline { synced, .. }) = work.first_mut() else {
        panic!("a pipeline")
    };
    synced.push(shape(&synced_doc(), None));
    let target = SyncTarget {
        table_id: [7; 16],
        schema: "public".to_owned(),
        relation: "scores".to_owned(),
        columns: vec![(1, "id".to_owned(), ColumnType::Bigint)],
    };

    let text = serde_json::to_string(&(&work, &target)).expect("text");

    assert_eq!(
        serde_json::from_str::<(Vec<BatchWork>, SyncTarget)>(&text).expect("read back"),
        (work, target)
    );
}
