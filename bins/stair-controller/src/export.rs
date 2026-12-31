// SPDX-License-Identifier: Apache-2.0
//! The sink export seam (P13.7 egress E1): the one place an edition plans the exports of an org
//! document's `sinks`. The open build passes none to [`crate::run_with`]: it refuses every `sinks`
//! entry and leaves stored `Egress` pipelines unscheduled.

use std::collections::BTreeMap;
use std::fmt;

use serde_json::Value;
use stair_bridge::{EgressPolicy, PgSchema, SecretName};
use stair_catalog::{OrgId, TableId, TaskSpecRecord};
use stair_org::OrgDocument;

pub use crate::org::ssl_mode_wire;

/// A login role of an org database, with the name of the secret that holds its password.
#[derive(Debug, Clone)]
pub struct RoleLogin {
    /// The role.
    pub user: String,
    /// The secret of its password.
    pub password: SecretName,
}

/// What a sink's task needs to know of its org.
#[derive(Debug, Clone)]
pub struct SinkOrg<'a> {
    /// The org.
    pub org: &'a OrgId,
    /// The org's database.
    pub database: String,
    /// The schema that holds the log and the progress rows.
    pub writer_schema: PgSchema,
    /// The secret of the catalog reader; `None` when the catalog is anonymous.
    pub catalog_secret: Option<SecretName>,
    /// The role that reads the table's log.
    pub log: RoleLogin,
    /// The egress progress role.
    pub progress: RoleLogin,
}

/// Where a table's rows are: what a `Materialize` spec says of its stream, layout and Iceberg
/// table. The apply reads it from the Lake table's spec; a CDC swap, from the new generation's
/// mirror spec.
#[derive(Debug, Clone)]
pub struct TableAt {
    /// The Lake stream, or the CDC stream of the read generation.
    pub stream: String,
    /// The table's layout, as its own spec carries it.
    pub layout: Value,
    /// The Iceberg table, or the read generation's mirror.
    pub source: Value,
}

/// A declared table whose stream is readable.
#[derive(Debug, Clone)]
pub struct BoundTable {
    /// Its declared name.
    pub name: String,
    /// Its table id.
    pub table_id: TableId,
    /// The declared name of each live column id.
    pub columns: Vec<(u32, String)>,
    /// Where its rows are.
    pub at: TableAt,
}

/// One export: the `sinks` entry, the table, and the input of its `Egress` spec.
#[derive(Debug, Clone, PartialEq)]
pub struct SinkRecord {
    /// The `sinks` entry.
    pub sink: String,
    /// The exported table.
    pub table: TableId,
    /// The spec's task input.
    pub input: String,
}

/// What an edition that exports to `sinks` decides. Pure: no store, no RPC, no clock.
pub trait SinkExport: fmt::Debug + Send + Sync + 'static {
    /// The refusals of the document's sinks, before any catalog write. `integrations` says
    /// `STAIR_INTEGRATIONS_URL` is set.
    ///
    /// # Errors
    ///
    /// The refusal, as the caller reads it.
    fn admit(
        &self,
        document: &OrgDocument,
        integrations: bool,
        policy: &EgressPolicy,
    ) -> Result<(), String>;

    /// Whether the org needs its egress progress role.
    fn needs_progress_role(&self, document: &OrgDocument) -> bool;

    /// Every export of the org, one per (entry, exported table) that is in `tables`.
    ///
    /// # Errors
    ///
    /// A task input that does not serialize.
    fn records(
        &self,
        org: &SinkOrg<'_>,
        document: &OrgDocument,
        tables: &[BoundTable],
    ) -> Result<Vec<SinkRecord>, serde_json::Error>;

    /// The stored egress `spec` moved to `at`; `None` when it holds no readable input.
    fn rebind_spec(&self, spec: &TaskSpecRecord, at: &TableAt) -> Option<TaskSpecRecord>;

    /// The exported tables that a source must not write, each with the refusal that says why.
    fn source_loops(&self, document: &OrgDocument) -> BTreeMap<String, String>;
}

/// A stand-in for an edition's sink planning, for the controller's own tests.
#[cfg(test)]
pub(crate) mod testing {
    use std::sync::Arc;

    use serde_json::json;
    use stair_org::SinkKind;

    use super::*;

    #[derive(Debug)]
    pub(crate) struct FakeSinks;

    pub(crate) fn fake_sinks() -> Option<Arc<dyn SinkExport>> {
        Some(Arc::new(FakeSinks))
    }

    impl SinkExport for FakeSinks {
        fn admit(&self, _: &OrgDocument, _: bool, _: &EgressPolicy) -> Result<(), String> {
            Ok(())
        }

        fn needs_progress_role(&self, _: &OrgDocument) -> bool {
            false
        }

        fn records(
            &self,
            _: &SinkOrg<'_>,
            document: &OrgDocument,
            tables: &[BoundTable],
        ) -> Result<Vec<SinkRecord>, serde_json::Error> {
            let mut records = Vec::new();
            for (id, sink) in &document.sinks {
                for name in &sink.exports {
                    let Some(table) = tables.iter().find(|table| table.name == *name) else {
                        continue;
                    };
                    records.push(SinkRecord {
                        sink: id.as_str().to_owned(),
                        table: table.table_id,
                        input: json!({
                            "stream": table.at.stream,
                            "layout": table.at.layout,
                            "source": table.at.source,
                        })
                        .to_string(),
                    });
                }
            }
            Ok(records)
        }

        fn rebind_spec(&self, spec: &TaskSpecRecord, at: &TableAt) -> Option<TaskSpecRecord> {
            let mut input: Value = serde_json::from_str(spec.input.as_deref()?).ok()?;
            input["stream"] = at.stream.clone().into();
            input["layout"] = at.layout.clone();
            input["source"] = at.source.clone();
            Some(TaskSpecRecord {
                input: Some(input.to_string()),
                ..spec.clone()
            })
        }

        fn source_loops(&self, document: &OrgDocument) -> BTreeMap<String, String> {
            document
                .sinks
                .iter()
                .filter(|(_, sink)| sink.kind == SinkKind::Webhook)
                .flat_map(|(id, sink)| {
                    sink.exports.iter().map(|name| {
                        let refusal = format!(
                            "sink `{}` exports `{name}`, which a source writes; a webhook on it \
                             would loop",
                            id.as_str()
                        );
                        (name.clone(), refusal)
                    })
                })
                .collect()
        }
    }
}
