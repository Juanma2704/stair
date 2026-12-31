// SPDX-License-Identifier: Apache-2.0
//! The tables a refresh reads and a change check watches (P12.46 SA6, SA15): loads each at its
//! current snapshot, and reads the log position that the snapshot covers.

use std::collections::BTreeMap;

use async_trait::async_trait;
use stair_bridge::{IcebergCatalog, IcebergError, LakeTableRef, SecretName, SecretSource, Table};
use stair_org::{IcebergName, SourceTable};
use tokio::sync::OnceCell;

use super::lake::connect_reader;
use super::view::stored_columns;
use crate::membership::Controller;
use crate::serve::catalog::{ControllerTables, Served, served};
use crate::sink::lake::watermark::WATERMARK_KEY;

/// One table pinned at the snapshot current when it was loaded.
#[derive(Clone)]
pub(crate) struct LoadedTable {
    pub(crate) table: Table,
    /// `None`: the table has no snapshot yet and reads as empty.
    pub(crate) snapshot_id: Option<i64>,
    /// The declared name of each column id.
    pub(crate) columns: Vec<(u32, String)>,
}

impl LoadedTable {
    /// `{iceberg table}@{stored watermark}` (E4): another mirror always differs, and a table
    /// with no commit has the text `{iceberg table}@`. A compaction copies the watermark.
    pub(crate) fn position(&self) -> String {
        let metadata = self.table.metadata();
        let watermark = metadata
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get(WATERMARK_KEY))
            .or_else(|| metadata.properties().get(WATERMARK_KEY));
        format!(
            "{}@{}",
            self.table.identifier(),
            watermark.map_or("", String::as_str)
        )
    }
}

/// Why a table cannot be read now.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SourceError {
    /// A mirror without its first copy, or a table without its Iceberg table.
    #[error("the table is not ready")]
    NotReady,
    /// A view that never refreshed.
    #[error("the view has no rows yet")]
    Empty,
    #[error("the catalog is unreachable: {0}")]
    Unreachable(String),
}

/// The one seam of the lanes: they are tested without an object store.
#[async_trait]
pub(crate) trait Sources: Send + Sync {
    async fn load(&self, label: &str) -> Result<LoadedTable, SourceError>;
}

/// The sources the controller named in the Batch input, read from the lake with the reader
/// credential. The catalog is connected on first use, and again after a failed connect.
pub(crate) struct LakeSources<C = Controller> {
    org: String,
    sources: BTreeMap<String, SourceTable>,
    secrets: SecretSource,
    controller: Option<C>,
    catalog: OnceCell<IcebergCatalog>,
}

impl<C: ControllerTables> LakeSources<C> {
    pub(crate) fn new(
        org: String,
        sources: BTreeMap<String, SourceTable>,
        secrets: SecretSource,
        controller: Option<C>,
    ) -> Self {
        Self {
            org,
            sources,
            secrets,
            controller,
            catalog: OnceCell::new(),
        }
    }

    /// Sources whose catalog is already open: the in-memory one in tests.
    #[cfg(test)]
    pub(crate) fn connected(mut self, catalog: IcebergCatalog) -> Self {
        self.catalog = OnceCell::new_with(Some(catalog));
        self
    }

    /// What the controller says about `label` now. `None`: it serves no such table.
    async fn ask(&self, label: &str) -> Result<Option<Served>, SourceError> {
        let Some(controller) = &self.controller else {
            return Ok(None);
        };
        served(controller, &self.org, label)
            .await
            .map_err(|error| SourceError::Unreachable(error.to_string()))
    }

    async fn catalog(
        &self,
        label: &str,
        reader: Option<SecretName>,
    ) -> Result<&IcebergCatalog, SourceError> {
        self.catalog
            .get_or_try_init(|| async {
                // The Batch input carries no reader secret; the controller's answer names it.
                let reader = match reader {
                    Some(reader) => Some(reader),
                    None => self.ask(label).await?.and_then(|answer| answer.reader),
                };
                connect_reader(reader.as_ref(), &self.secrets)
                    .await
                    .map_err(|error| SourceError::Unreachable(error.to_string()))
            })
            .await
    }
}

fn lake_table(name: &IcebergName) -> LakeTableRef {
    LakeTableRef {
        namespace: name.namespace.clone(),
        table: name.table.clone(),
    }
}

#[async_trait]
impl<C: ControllerTables> Sources for LakeSources<C> {
    async fn load(&self, label: &str) -> Result<LoadedTable, SourceError> {
        let source = self.sources.get(label).ok_or(SourceError::NotReady)?;
        let is_view = matches!(source, SourceTable::View { .. });
        // `columns` is `None` for a view, whose table lists its own.
        let (lake, columns, reader) = match source {
            SourceTable::Analytical { table, columns } => {
                (lake_table(table), Some(columns.clone()), None)
            }
            // The read generation moves with a rebuild, so the mirror is asked for each time.
            SourceTable::Operational { label: declared } => {
                let answer = self.ask(declared).await?.ok_or(SourceError::NotReady)?;
                (answer.table, Some(answer.columns), answer.reader)
            }
            SourceTable::View { table } => (lake_table(table), None, None),
        };
        let unreachable = |error: IcebergError| SourceError::Unreachable(error.to_string());
        let ident = lake.ident().map_err(unreachable)?;
        let table = match self.catalog(label, reader).await?.load_table(&ident).await {
            Ok(table) => table,
            // A new org's namespace can be missing as its tables are.
            Err(IcebergError::TableNotFound { .. } | IcebergError::NamespaceNotFound { .. }) => {
                return Err(if is_view {
                    SourceError::Empty
                } else {
                    SourceError::NotReady
                });
            }
            Err(error) => return Err(unreachable(error)),
        };
        let snapshot_id = table.metadata().current_snapshot_id();
        let columns = match columns {
            // A mirror gains a column when its task restarts on the new layout, so it can
            // trail the controller's answer.
            Some(columns) => {
                let schema = table.metadata().current_schema();
                let lacks = |id: u32| schema.field_by_name(&format!("c{id}")).is_none();
                if columns.iter().any(|(id, _)| lacks(*id)) {
                    return Err(SourceError::NotReady);
                }
                columns
            }
            None => {
                let stored = stored_columns(&table).filter(|_| snapshot_id.is_some());
                let stored = stored.ok_or(SourceError::Empty)?;
                stored.into_iter().map(|c| (c.id, c.name)).collect()
            }
        };
        Ok(LoadedTable {
            table,
            snapshot_id,
            columns,
        })
    }
}

#[cfg(test)]
mod tests {
    use stair_control::pb::control as pb;
    use stair_org::MaterializedView;

    use super::*;
    use crate::batch::view::testing::{Lake, NAMESPACE, numbers};
    use crate::serve::catalog::namespace_of;

    fn name(table: &str) -> IcebergName {
        IcebergName {
            namespace: NAMESPACE.to_owned(),
            table: table.to_owned(),
        }
    }

    fn sources(
        lake: &Lake,
        entries: Vec<(&str, SourceTable)>,
        controller: Option<Answers>,
    ) -> LakeSources<Answers> {
        let entries = entries
            .into_iter()
            .map(|(label, source)| (label.to_owned(), source))
            .collect();
        LakeSources::new(
            "acme".to_owned(),
            entries,
            SecretSource::from_env(),
            controller,
        )
        .connected(lake.catalog.clone())
    }

    struct Answers(Result<pb::GetStairTableResponse, tonic::Status>);

    impl ControllerTables for Answers {
        fn get(
            &self,
            _request: pb::GetStairTableRequest,
        ) -> impl std::future::Future<Output = Result<pb::GetStairTableResponse, tonic::Status>> + Send
        {
            std::future::ready(self.0.clone())
        }
    }

    fn mirror(table: &str, column_ids: &[u32]) -> Answers {
        let columns = column_ids
            .iter()
            .map(|id| pb::StairTableColumn {
                id: *id,
                name: format!("n{id}"),
                ..Default::default()
            })
            .collect();
        let shape = pb::OperationalShape {
            mirror: Some(pb::LakeTableRef {
                namespace: namespace_of("acme"),
                table: table.to_owned(),
            }),
            ..Default::default()
        };
        Answers(Ok(pb::GetStairTableResponse {
            answer: Some(pb::get_stair_table_response::Answer::Table(
                pb::StairTable {
                    shape: Some(pb::stair_table::Shape::Operational(shape)),
                    columns,
                    ..Default::default()
                },
            )),
        }))
    }

    fn analytical(table: &str) -> SourceTable {
        SourceTable::Analytical {
            table: name(table),
            columns: vec![(1, "n".to_owned())],
        }
    }

    #[tokio::test]
    async fn refresh_sources_tell_a_missing_table_from_a_view_that_never_refreshed() {
        let lake = Lake::new("sources_missing").await;
        let view = SourceTable::View {
            table: name("v_daily"),
        };
        let sources = sources(
            &lake,
            vec![("clicks", analytical("t_clicks")), ("daily", view)],
            None,
        );

        let table = sources.load("clicks").await;
        assert!(matches!(table, Err(SourceError::NotReady)));
        let view = sources.load("daily").await;
        assert!(matches!(view, Err(SourceError::Empty)));
        let unnamed = sources.load("other").await;
        assert!(matches!(unnamed, Err(SourceError::NotReady)));

        lake.faults.set_down(true);
        let down = sources.load("clicks").await;
        assert!(matches!(down, Err(SourceError::Unreachable(_))));
    }

    #[tokio::test]
    async fn refresh_sources_a_position_names_the_table_and_its_watermark() {
        let lake = Lake::new("sources_position").await;
        lake.replace(&numbers("t_clicks"), &[1, 2])
            .await
            .expect("rows");
        let view = SourceTable::View {
            table: name("t_clicks"),
        };
        let sources = sources(
            &lake,
            vec![("clicks", analytical("t_clicks")), ("daily", view)],
            None,
        );

        let uncommitted = sources.load("clicks").await.expect("load");
        assert_eq!(uncommitted.position(), format!("{NAMESPACE}.t_clicks@"));
        assert_eq!(uncommitted.columns, [(1, "n".to_owned())]);
        assert!(uncommitted.snapshot_id.is_some());
        // A view lists its own columns in its table.
        let listed = sources.load("daily").await.expect("load");
        assert_eq!(listed.columns, [(1, "n".to_owned())]);

        lake.watermark("t_clicks", "w7").await;
        let committed = sources.load("clicks").await.expect("load");
        assert_eq!(committed.position(), format!("{NAMESPACE}.t_clicks@w7"));
    }

    #[tokio::test]
    async fn refresh_sources_a_mirror_is_not_ready_until_it_is_named_and_complete() {
        let lake = Lake::new("sources_mirror").await;
        let writer: MaterializedView = numbers("t_orders");
        lake.replace(&writer, &[1]).await.expect("rows");
        let orders = || {
            vec![(
                "orders",
                SourceTable::Operational {
                    label: "orders".to_owned(),
                },
            )]
        };

        let none = Answers(Err(tonic::Status::not_found("no table")));
        let unnamed = sources(&lake, orders(), Some(none)).load("orders").await;
        assert!(matches!(unnamed, Err(SourceError::NotReady)));
        let silent = Answers(Err(tonic::Status::unavailable("down")));
        let silent = sources(&lake, orders(), Some(silent)).load("orders").await;
        assert!(matches!(silent, Err(SourceError::Unreachable(_))));

        // The answer names a table of the org's namespace, which the lake here holds under
        // another one, so the two halves are checked apart.
        let answer = mirror("t_orders", &[1]);
        let elsewhere = sources(&lake, orders(), Some(answer)).load("orders").await;
        assert!(matches!(elsewhere, Err(SourceError::NotReady)));
        lake.copy_into(&namespace_of("acme"), "t_orders").await;
        let complete = sources(&lake, orders(), Some(mirror("t_orders", &[1])));
        let loaded = complete.load("orders").await.expect("mirror");
        assert_eq!(loaded.columns, [(1, "n1".to_owned())]);
        // A column the mirror does not store yet.
        let trailing = sources(&lake, orders(), Some(mirror("t_orders", &[1, 2])));
        let trailing = trailing.load("orders").await;
        assert!(matches!(trailing, Err(SourceError::NotReady)));
    }
}
