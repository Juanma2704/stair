// SPDX-License-Identifier: Apache-2.0
//! The Batch task's work: what the document declares, what the controller compares and
//! stores, and what the worker runs (P12.46 PD2). Decode and shape only.

use std::collections::{BTreeMap, BTreeSet};

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use crate::names::{TableLabel, is_reserved_table_label};
use crate::{
    ColumnEntry, OrgDocument, OrgError, SyncTarget, SyncedTable, TableEntryKind, require_columns,
    require_ident,
};

/// One `schedules` entry: a write function on a slot grid (P12.46 SA2). It has no field
/// that names a key or a principal (SA-L4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// Schedule name, one schedule per name.
    pub name: String,
    /// The slot grid.
    #[serde(flatten)]
    pub every: Every,
    /// What each slot calls.
    pub call: FunctionCall,
}

// `serde` does not combine `flatten` with `deny_unknown_fields`, so the closed shape is
// spelled out flat here.
impl<'de> Deserialize<'de> for Schedule {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Flat {
            name: String,
            every: String,
            #[serde(default)]
            offset: Option<String>,
            call: FunctionCall,
        }
        let Flat {
            name,
            every,
            offset,
            call,
        } = Flat::deserialize(deserializer)?;
        Ok(Self {
            name,
            every: Every { every, offset },
            call,
        })
    }
}

/// A slot grid as written (P12.31). The controller parses the durations.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Every {
    /// Slot spacing, such as `24h` or `1d`.
    pub every: String,
    /// Shift of the slots from the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<String>,
}

/// A call of one declared function with literal arguments.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FunctionCall {
    /// Function name.
    pub function: String,
    /// Arguments by parameter name.
    #[serde(default)]
    pub args: BTreeMap<String, Value>,
}

/// One unit of work of the Batch task.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BatchWork {
    /// One schedule.
    Schedule(Schedule),
    /// One pipeline with its views in name order.
    Pipeline {
        /// Pipeline name.
        name: String,
        /// What starts a run.
        refresh: Refresh,
        /// The declarations of its views.
        views: Vec<MaterializedView>,
        /// The synced tables that its views fill (P12.48 PD4).
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        synced: Vec<SyncedTable>,
    },
}

impl BatchWork {
    /// The name of the schedule or the pipeline.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Schedule(schedule) => &schedule.name,
            Self::Pipeline { name, .. } => name,
        }
    }
}

/// One materialized view: a table that each refresh replaces with its query's result
/// (P12.46 SA7). It has no key and no trigger of its own.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MaterializedView {
    /// The table's name.
    pub name: String,
    /// Columns in declared order.
    pub columns: Vec<ColumnEntry>,
    /// One query over the lake.
    pub query: String,
}

/// A set of views with one trigger (P12.46 SA15).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Pipeline {
    /// Pipeline name.
    pub name: String,
    /// The views it refreshes. The list order means nothing.
    pub views: Vec<String>,
    /// What starts a run.
    pub refresh: Refresh,
}

/// What starts a pipeline run: exactly one of the two.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Refresh {
    /// A slot grid.
    Every(Every),
    /// A change in one of these tables.
    OnChange {
        /// Table labels.
        on_change: Vec<String>,
    },
}

/// The Batch task's whole input. The controller writes it, the worker reads it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BatchInput {
    /// Hex SHA-256 of the text of `work`, from the controller.
    pub document: String,
    /// Every unit of work, in name order.
    pub work: Vec<BatchWork>,
    /// Every table that a view reads or a pipeline watches, by label.
    pub sources: BTreeMap<String, SourceTable>,
    /// Where each synced table is written, by label. Outside `document`'s fingerprint.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub synced: BTreeMap<String, SyncTarget>,
    /// The login that runs the clock and the refreshes.
    pub writer: OrgLogin,
    /// The login that runs functions.
    pub table_api: OrgLogin,
    /// The secret name of the lake catalog writer, when the deployment has one.
    pub lake_writer_secret: Option<String>,
}

/// Where the worker reads one source table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub enum SourceTable {
    /// A Lake table and the declared name of each of its column ids.
    Analytical {
        /// The Iceberg table.
        table: IcebergName,
        /// `(column id, declared name)`.
        columns: Vec<(u32, String)>,
    },
    /// An Operational table, read through its CDC mirror.
    Operational {
        /// The declared label.
        label: String,
    },
    /// A materialized view.
    View {
        /// The Iceberg table.
        table: IcebergName,
    },
}

/// The name of one Iceberg table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct IcebergName {
    /// Namespace.
    pub namespace: String,
    /// Table name.
    pub table: String,
}

/// One org database login: the role and the name of its password secret.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct OrgLogin {
    /// Role name.
    pub user: String,
    /// Secret name, never a value.
    pub secret: String,
}

impl OrgDocument {
    /// The declared work in name order, so equal documents give equal text.
    #[must_use]
    pub fn batch_work(&self) -> Vec<BatchWork> {
        let pipelines = self.pipelines.iter().map(|pipeline| {
            let mut views: Vec<MaterializedView> = self
                .materialized_views
                .iter()
                .filter(|view| pipeline.views.contains(&view.name))
                .cloned()
                .collect();
            views.sort_by(|a, b| a.name.cmp(&b.name));
            BatchWork::Pipeline {
                name: pipeline.name.clone(),
                refresh: pipeline.refresh.clone(),
                views,
                synced: Vec::new(),
            }
        });
        let mut work: Vec<BatchWork> = self
            .schedules
            .iter()
            .cloned()
            .map(BatchWork::Schedule)
            .chain(pipelines)
            .collect();
        work.sort_by(|a, b| a.name().cmp(b.name()));
        work
    }

    /// Views and pipelines of P12.46 SA7 and SA15: names, columns, one pipeline per view, a
    /// trigger that can fire, and no export. Queries and grids are the controller's check.
    pub(crate) fn validate_views(&self) -> Result<(), OrgError> {
        let views = self.validate_view_entries()?;
        self.validate_pipelines(&views)?;
        for (id, sink) in &self.sinks {
            if let Some(view) = sink
                .exports
                .iter()
                .find(|name| views.contains(&name.to_ascii_lowercase()))
            {
                return Err(OrgError::ExportsView {
                    sink: id.as_str().to_owned(),
                    view: view.clone(),
                });
            }
        }
        Ok(())
    }

    /// The folded names of the views, each a table name that no other section holds.
    fn validate_view_entries(&self) -> Result<BTreeSet<String>, OrgError> {
        let (labels, stream_tables) = self.table_namespace();
        let tables: BTreeSet<String> = labels
            .into_iter()
            .chain(stream_tables)
            .chain(self.tables.keys().map(String::as_str))
            .map(str::to_ascii_lowercase)
            .collect();
        let mut views = BTreeSet::new();
        for view in &self.materialized_views {
            if !TableLabel::parse(&view.name).is_ok_and(|label| !is_reserved_table_label(&label)) {
                return Err(OrgError::ViewName {
                    name: view.name.clone(),
                });
            }
            let folded = view.name.to_ascii_lowercase();
            if tables.contains(&folded) {
                return Err(OrgError::TableNameConflict {
                    name: view.name.clone(),
                });
            }
            if !views.insert(folded) {
                return Err(OrgError::DuplicateName {
                    what: "materialized view",
                    name: view.name.clone(),
                });
            }
            require_columns(&view.name, &view.columns, "materialized view")?;
        }
        Ok(views)
    }

    fn validate_pipelines(&self, views: &BTreeSet<String>) -> Result<(), OrgError> {
        let declared: BTreeSet<&str> = self
            .materialized_views
            .iter()
            .map(|view| view.name.as_str())
            .collect();
        let mut names = BTreeSet::new();
        let mut listed = BTreeSet::new();
        for pipeline in &self.pipelines {
            require_ident(&pipeline.name, "pipeline name")?;
            if !names.insert(pipeline.name.as_str()) {
                return Err(OrgError::DuplicateName {
                    what: "pipeline",
                    name: pipeline.name.clone(),
                });
            }
            if pipeline.views.is_empty() {
                return Err(OrgError::EmptyPipeline {
                    pipeline: pipeline.name.clone(),
                });
            }
            for view in &pipeline.views {
                if !declared.contains(view.as_str()) {
                    return Err(OrgError::UnknownView {
                        pipeline: pipeline.name.clone(),
                        view: view.clone(),
                    });
                }
                if !listed.insert(view.as_str()) {
                    return Err(OrgError::ViewListedTwice { view: view.clone() });
                }
            }
            if let Refresh::OnChange { on_change } = &pipeline.refresh {
                self.validate_watched(&pipeline.name, on_change, views)?;
            }
        }
        match declared.difference(&listed).next() {
            Some(view) => Err(OrgError::ViewWithoutPipeline {
                view: (*view).to_owned(),
            }),
            None => Ok(()),
        }
    }

    /// An `on_change` names declared tables that a refresh can read.
    fn validate_watched(
        &self,
        pipeline: &str,
        watched: &[String],
        views: &BTreeSet<String>,
    ) -> Result<(), OrgError> {
        let pipeline = || pipeline.to_owned();
        if watched.is_empty() {
            return Err(OrgError::OnChangeEmpty {
                pipeline: pipeline(),
            });
        }
        for table in watched {
            if views.contains(&table.to_ascii_lowercase()) {
                return Err(OrgError::OnChangeView {
                    pipeline: pipeline(),
                    view: table.clone(),
                });
            }
            let Some(entry) = self.tables.get(table) else {
                return Err(OrgError::OnChangeUnknownTable {
                    pipeline: pipeline(),
                    table: table.clone(),
                });
            };
            if entry.kind == TableEntryKind::Operational && !self.cdc() {
                return Err(OrgError::OnChangeCdcOff {
                    pipeline: pipeline(),
                    table: table.clone(),
                });
            }
        }
        Ok(())
    }

    /// Schedule names are plain and distinct. Targets and arguments are the controller's check.
    pub(crate) fn validate_schedules(&self) -> Result<(), OrgError> {
        let mut names = BTreeSet::new();
        for schedule in &self.schedules {
            require_ident(&schedule.name, "schedule name")?;
            if !names.insert(schedule.name.as_str()) {
                return Err(OrgError::DuplicateName {
                    what: "schedule",
                    name: schedule.name.clone(),
                });
            }
        }
        Ok(())
    }
}
