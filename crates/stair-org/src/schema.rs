// SPDX-License-Identifier: Apache-2.0
//! JSON Schema of the org document (P16.1 D4).

use schemars::generate::SchemaSettings;

use crate::OrgDocument;

/// JSON Schema (draft 2020-12, deserialize contract) of `OrgDocument`, pretty-printed.
pub fn document_schema() -> String {
    let schema = SchemaSettings::draft2020_12()
        .for_deserialize()
        .into_generator()
        .into_root_schema_for::<OrgDocument>();
    // A `Schema` is a JSON object or bool; printing it cannot fail.
    serde_json::to_string_pretty(&schema).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::*;

    fn schema() -> Value {
        serde_json::from_str(&document_schema()).expect("schema is JSON")
    }

    /// The schema text with every branch, for substring checks on closed spellings.
    fn text() -> String {
        document_schema()
    }

    /// The console's schema fixture is the text the server serves. Regenerate with
    /// `STAIR_WRITE_SCHEMA_FIXTURE=1`.
    #[test]
    fn console_fixture_matches_document_schema() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/org-document.schema.json"
        );
        if std::env::var_os("STAIR_WRITE_SCHEMA_FIXTURE").is_some() {
            std::fs::create_dir_all(std::path::Path::new(path).parent().expect("parent"))
                .expect("create fixture dir");
            std::fs::write(path, document_schema()).expect("write fixture");
        }
        let fixture = std::fs::read_to_string(path).expect("read fixture");
        // Compared as JSON: member order follows `serde_json`'s `preserve_order`, which another
        // workspace crate turns on, so the byte order of a workspace build differs from `-p`.
        assert_eq!(
            serde_json::from_str::<Value>(&fixture).expect("fixture is JSON"),
            schema(),
            "fixture drifted from document_schema()"
        );
    }

    #[test]
    fn cdc_setting_schema_is_closed_boolean() {
        let root = schema();
        let settings = &root["$defs"]["Settings"];
        assert_eq!(settings["additionalProperties"], false);
        assert_eq!(settings["properties"]["cdc"]["type"], "boolean");
    }

    #[test]
    fn dataset_in_schema_with_the_old_spelling_deprecated() {
        let root = schema();
        let fields = &root["$defs"]["TableEntry"]["properties"];
        assert!(fields["dataset"].is_object(), "{fields}");
        assert_eq!(fields["schema"]["deprecated"], true, "{fields}");
        assert!(fields["dataset"].get("deprecated").is_none(), "{fields}");
    }

    /// P12.48 V35: the schema offers a synced table, in the document's own spelling.
    #[test]
    fn synced_open_the_published_schema_has_from_and_move_edits() {
        let entry = &schema()["$defs"]["TableEntry"];
        let fields = &entry["properties"];
        assert_eq!(
            fields["from"]["type"],
            serde_json::json!(["string", "null"]),
            "{fields}"
        );
        assert_eq!(
            fields["moveEdits"]["additionalProperties"]["type"], "string",
            "{fields}"
        );
        assert!(fields.get("move_edits").is_none(), "{fields}");
        // A plain table needs neither.
        let required = entry["required"].as_array().expect("required");
        assert!(
            !required
                .iter()
                .any(|name| name == "from" || name == "moveEdits"),
            "{required:?}"
        );
    }

    #[test]
    fn root_is_closed() {
        let root = schema();
        assert_eq!(root["additionalProperties"], false);
        assert_eq!(
            root["$schema"],
            "https://json-schema.org/draft/2020-12/schema"
        );
    }

    #[test]
    fn sink_lists_every_type() {
        let defs = &schema()["$defs"]["Sink"]["oneOf"];
        let types: Vec<&str> = defs
            .as_array()
            .expect("oneOf")
            .iter()
            .map(|b| b["properties"]["type"]["const"].as_str().expect("const"))
            .collect();
        assert_eq!(
            types,
            [
                "postgresql",
                "timescaledb",
                "supabase",
                "influxdb",
                "webhook"
            ]
        );
        let webhook = &defs[4];
        assert_eq!(webhook["additionalProperties"], false);
        assert_eq!(webhook["properties"]["fields"]["type"], "object");
        assert!(webhook["properties"]["fields"]["description"].is_string());
    }

    #[test]
    fn returns_has_every_form() {
        let forms = &schema()["$defs"]["ReturnsEntry"]["oneOf"];
        let tokens: Vec<&str> = forms[0]["enum"]
            .as_array()
            .expect("enum")
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(tokens.contains(&"void") && tokens.contains(&"bigint"));
        assert_eq!(forms[1]["pattern"], r"^setof \S+$");
        assert!(
            forms[2]["$ref"]
                .as_str()
                .is_some_and(|r| r.ends_with("TableForm"))
        );
    }

    #[test]
    fn stream_workflow_has_no_triggers() {
        let props = &schema()["$defs"]["StreamWorkflow"]["properties"];
        assert!(props.get("triggers").is_none());
        assert!(props.get("tables").is_some());
    }

    #[test]
    fn param_type_is_the_function_enum() {
        let defs = schema();
        let ty = &defs["$defs"]["ParamEntry"]["properties"]["type"];
        assert_eq!(ty["enum"].as_array().expect("enum").len(), 8);
        assert!(text().contains("\"double precision\""));
    }
}
