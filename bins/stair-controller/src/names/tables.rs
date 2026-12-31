// SPDX-License-Identifier: Apache-2.0
//! Apply-time decode of a Lake-wave document: its `tables` entries, plus the
//! parse check on its sink section (P12.27 Q-M8, PA-M9 layer 1).
//! Whether a referenced relation exists is PA-M9 layer 2, not checked here.

use stair_org::names::{
    OrgLabel, ServingSchemaLabel, TableLabel, TableRef, is_reserved_table_label,
};
use stair_org::{OrgDocument, OrgError, SinkParams, TableEntry};

/// One `tables` entry whose label passed (P7.6 D14).
#[derive(Clone, Debug)]
pub(crate) struct TableEntryDecl {
    /// Checked `public` relation label.
    pub(crate) name: TableLabel,
    /// The authored entry; its schema route is `DerivationRoute::Declared`.
    pub(crate) entry: TableEntry,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TablesError {
    #[error("{0}")]
    Authored(OrgError),
    #[error("{}", .0.join("; "))]
    Refused(Vec<String>),
}

/// Strict authored parse and structure, then every refusal the checks raise.
pub(crate) fn decode_tables(org: &str, json: &str) -> Result<Vec<TableEntryDecl>, TablesError> {
    let doc = OrgDocument::parse_authored(json).map_err(TablesError::Authored)?;
    doc.validate_structure().map_err(TablesError::Authored)?;
    let mut refused = Vec::new();
    if let Err(err) = OrgLabel::parse(org) {
        refused.push(format!("org `{org}`: {err:?}"));
    }
    let tables = table_entries(&doc, &mut refused);
    sink_checks(&doc, &mut refused);
    if refused.is_empty() {
        Ok(tables)
    } else {
        Err(TablesError::Refused(refused))
    }
}

fn table_entries(doc: &OrgDocument, refused: &mut Vec<String>) -> Vec<TableEntryDecl> {
    let mut tables = Vec::new();
    for (written, entry) in &doc.tables {
        match TableLabel::parse(written) {
            Ok(name) if is_reserved_table_label(&name) => {
                refused.push(format!("table `{written}`: reserved label"));
            }
            Ok(name) => tables.push(TableEntryDecl {
                name,
                entry: entry.clone(),
            }),
            Err(err) => refused.push(format!("table `{written}`: {err:?}")),
        }
    }
    tables
}

fn sink_checks(doc: &OrgDocument, refused: &mut Vec<String>) {
    for (id, sink) in &doc.sinks {
        if let SinkParams::Postgres(params) = &sink.params
            && let Err(err) = ServingSchemaLabel::parse(&params.schema)
        {
            refused.push(format!(
                "sink `{}` schema `{}`: {err:?}",
                id.as_str(),
                params.schema
            ));
        }
        for export in &sink.exports {
            table_ref(export, refused);
        }
    }
}

fn table_ref(written: &str, refused: &mut Vec<String>) {
    let parts: Vec<&str> = if written.is_empty() {
        Vec::new()
    } else {
        written.split('.').collect()
    };
    if let Err(err) = TableRef::from_parts(&parts) {
        refused.push(format!("`{written}`: {err:?}"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORG: &str = "acme";

    fn lake_doc(extra: &str) -> String {
        format!(
            r#"{{
                "tables": {{"orders": {{"kind": "lake", "write": "append_only",
                    "columns": [{{"name": "id", "type": "bigint"}}]}}}}
                {extra}
            }}"#
        )
    }

    fn sink(schema: &str, export: &str) -> String {
        lake_doc(&format!(
            r#", "sinks": {{"wh": {{"type": "postgresql", "host": "h", "user": "u",
                "password": "p", "database": "d", "schema": "{schema}",
                "exports": ["{export}"]}}}}"#
        ))
    }

    fn refused(json: &str) -> String {
        match decode_tables(ORG, json).expect_err("refused") {
            TablesError::Refused(all) => all.join("; "),
            TablesError::Authored(err) => panic!("authored: {err}"),
        }
    }

    #[test]
    fn a_lake_document_yields_its_table_entries() {
        let tables = decode_tables(ORG, &lake_doc("")).expect("decode");
        let names: Vec<_> = tables.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["orders"]);
    }

    #[test]
    fn a_good_sink_passes() {
        assert!(decode_tables(ORG, &sink("public", "public.orders")).is_ok());
    }

    #[test]
    fn a_bad_table_label_or_org_is_refused() {
        let json = lake_doc("").replace("orders", "bad name");
        assert!(refused(&json).contains("bad name"));
        assert!(decode_tables("Bad Org", &lake_doc("")).is_err());
    }

    #[test]
    fn a_bad_export_name_is_refused() {
        let export = sink("public", "other.public.t");
        assert!(refused(&export).contains("other.public.t"));
    }

    #[test]
    fn a_bad_postgres_sink_schema_is_refused() {
        assert!(refused(&sink("bad schema", "public.orders")).contains("bad schema"));
    }
}
