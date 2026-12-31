// SPDX-License-Identifier: Apache-2.0
//! List and describe (REST § 3.5). No token. Under `enforce` both open one short read-only
//! transaction in the org database for the gate; describe of a view also reads it for
//! its columns (P12.40 D-BO7).

pub use crate::directory::TableSummary;

use std::sync::Arc;

use stair_bridge::PgSession;

use crate::TableService;
use crate::WriteMode;
use crate::authz::HeldGate;
use crate::error::Refusal;
use crate::gate::Privilege;
use crate::model::{
    ColumnDecl, ColumnName, OrgId, Principal, ResolvedTable, TableKind, TableName, TableShape,
};
use crate::orgdb::TxnMode;
use crate::query::{self, Page};
use crate::route::{Capabilities, capabilities, column_operators};
use crate::service::bare;

/// One declared column an agent can name in a filter (U-RD1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribedColumn {
    pub name: ColumnName,
    pub ty: stair_bridge::LogicalType,
    pub nullable: bool,
    pub key: bool,
    pub operators: &'static [&'static str],
}

/// The describe reply, before the binary adds `limits` and the stage join.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableDescription {
    pub name: TableName,
    pub kind: TableKind,
    pub schema_revision: u64,
    pub columns: Vec<DescribedColumn>,
    pub key: Vec<ColumnName>,
    pub write_mode: Option<WriteMode>,
    pub caps: Capabilities,
    /// `Some("view")` for a materialized view, which has no catalog row (P12.40 PD7).
    pub producer: Option<&'static str>,
}

impl TableService {
    /// The only code that returns table summaries (AZ-4). It reads every summary, keeps the
    /// ones the caller may read, sorts by label, then applies `offset` and `limit` (PD7), so
    /// pages are full and stable. Under `enforce` a non-member who is no superadmin is `NotFound`.
    pub async fn list(
        &self,
        org: &OrgId,
        caller: &Principal,
        page: Page,
    ) -> Result<Vec<TableSummary>, Refusal> {
        let limit = page
            .limit
            .map(|asked| asked.min(self.bounds.max_rows))
            .unwrap_or(self.bounds.max_rows);
        let mut rows = self
            .directory
            .list(
                org,
                Page {
                    offset: 0,
                    limit: None,
                },
            )
            .await
            .map_err(bare)?;
        if self.orgs.enforced() {
            self.org_role(org, caller).await?;
            let ids: Vec<_> = rows.iter().map(|row| row.table_id).collect();
            let (owned, readable_ids) = (caller.clone(), ids);
            let gate = HeldGate(Arc::clone(&self.authz.gate));
            let readable = self
                .orgs
                .in_org(
                    org,
                    caller,
                    &self.bounds,
                    TxnMode::ReadOnly,
                    async move |db: &mut PgSession| {
                        let gate = gate.clone();
                        gate.readable(db, owned.clone(), readable_ids.clone()).await
                    },
                )
                .await
                .map_err(bare)?;
            rows.retain(|row| readable.contains(&row.table_id));
        }
        rows.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
        Ok(rows
            .into_iter()
            .skip(usize::try_from(page.offset).unwrap_or(usize::MAX))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .collect())
    }

    /// A read gate on the resolved table (D6): a caller who may not read it gets `NotFound`.
    pub async fn describe(
        &self,
        org: &OrgId,
        caller: &Principal,
        name: &TableName,
    ) -> Result<TableDescription, Refusal> {
        let table = self.resolve(org, caller, name).await?;
        self.gate_alone(&table, caller, Privilege::Read).await?;
        Ok(describe_table(&table))
    }
}

fn describe_table(table: &ResolvedTable) -> TableDescription {
    let append_only = table.kind() == TableKind::Lake && table.write_mode == WriteMode::AppendOnly;
    let key = if append_only {
        Vec::new()
    } else {
        table.key.clone()
    };
    let columns = table
        .columns
        .iter()
        .filter_map(|decl| described_column(decl, &key))
        .collect();
    TableDescription {
        name: table.name.clone(),
        kind: table.kind(),
        schema_revision: table.schema_revision,
        columns,
        key,
        write_mode: match table.kind() {
            TableKind::Operational => None,
            TableKind::Lake => Some(table.write_mode),
        },
        caps: capabilities(table),
        producer: matches!(table.shape, TableShape::View { .. }).then_some("view"),
    }
}

fn described_column(decl: &ColumnDecl, key: &[ColumnName]) -> Option<DescribedColumn> {
    let ty = query::logical_of(&decl.data_type)?;
    Some(DescribedColumn {
        name: decl.name.clone(),
        ty,
        nullable: decl.nullable,
        key: key.iter().any(|name| name.as_str() == decl.name.as_str()),
        operators: column_operators(decl),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use stair_bridge::SecretSource;
    use stair_log::MemLog;

    use super::*;
    use crate::AuthMode;
    use crate::TableDirectory;
    use crate::error::TableError;
    use crate::logs::FixedLog;
    use crate::model::{ColumnDecl, OrgId, PgRelation, PhysicalTableId, SecretRef, TableShape};
    use crate::orgdb::OrgDatabases;
    use crate::query::Bounds;
    use crate::token::LogFormat;

    struct Fake {
        resolves: AtomicUsize,
        listed: Mutex<Option<Page>>,
    }

    #[async_trait]
    impl TableDirectory for Fake {
        async fn resolve(
            &self,
            org: &OrgId,
            name: &TableName,
        ) -> Result<ResolvedTable, TableError> {
            self.resolves.fetch_add(1, Ordering::SeqCst);
            if name.as_str() == "missing" {
                return Err(TableError::NotFound);
            }
            Ok(sample(org, name))
        }

        async fn list(&self, _: &OrgId, page: Page) -> Result<Vec<TableSummary>, TableError> {
            *self.listed.lock().expect("page") = Some(page);
            Ok(vec![
                TableSummary {
                    name: TableName::new("zeta"),
                    kind: TableKind::Lake,
                    schema_revision: 2,
                    table_id: [2; 16],
                    key_columns: 0,
                },
                TableSummary {
                    name: TableName::new("alpha"),
                    kind: TableKind::Operational,
                    schema_revision: 1,
                    table_id: [1; 16],
                    key_columns: 1,
                },
            ])
        }
    }

    fn sample(org: &OrgId, name: &TableName) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new("phys"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 7,
            columns: vec![
                ColumnDecl {
                    name: ColumnName::new("id"),
                    data_type: "bigint".into(),
                    nullable: false,
                    column_id: 0,
                },
                ColumnDecl {
                    name: ColumnName::new("weird"),
                    data_type: "numeric".into(),
                    nullable: true,
                    column_id: 0,
                },
                ColumnDecl {
                    name: ColumnName::new("name"),
                    data_type: "varchar".into(),
                    nullable: true,
                    column_id: 0,
                },
            ],
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "acme".into(),
                    table: "items".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
        }
    }

    fn service(fake: Arc<Fake>) -> TableService {
        TableService::new(
            fake,
            Arc::new(FixedLog(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
            Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
            None,
            Bounds::default(),
            std::time::Duration::from_secs(1),
        )
    }

    #[test]
    fn view_describe_leaves_other_shapes_without_a_producer() {
        let table = sample(&OrgId::new("acme"), &TableName::new("items"));

        assert_eq!(describe_table(&table).producer, None);
    }

    #[tokio::test]
    async fn list_sorts_by_name_then_pages_and_does_not_resolve() {
        let (org, caller) = (OrgId::new("acme"), Principal::org(&OrgId::new("acme")));
        let fake = Arc::new(Fake {
            resolves: AtomicUsize::new(0),
            listed: Mutex::new(None),
        });
        let rows = service(fake.clone())
            .list(
                &org,
                &caller,
                Page {
                    offset: 0,
                    limit: Some(9_000),
                },
            )
            .await
            .expect("list");
        assert_eq!(
            rows.iter().map(|row| row.name.as_str()).collect::<Vec<_>>(),
            ["alpha", "zeta"]
        );
        // PD7: the directory is asked for every row; the page applies after the sort.
        let page = fake.listed.lock().expect("page").expect("recorded");
        assert_eq!(
            page,
            Page {
                offset: 0,
                limit: None,
            }
        );
        assert_eq!(fake.resolves.load(Ordering::SeqCst), 0);

        let second = service(fake.clone())
            .list(
                &org,
                &caller,
                Page {
                    offset: 1,
                    limit: Some(1),
                },
            )
            .await
            .expect("second page");
        assert_eq!(
            second
                .iter()
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>(),
            ["zeta"]
        );
    }

    /// V28 structure (AZ-4, PD7): `list` filters before it pages, and no other code in the
    /// service returns summaries.
    #[test]
    fn gate_list_filters_before_it_pages_and_is_the_only_summary_path() {
        let source = include_str!("describe.rs");
        let list = &source[source.find("pub async fn list(").expect("list")..];
        let list = &list[..list.find("pub async fn describe(").expect("describe")];
        let readable = list.find(".readable(").expect("readable");
        for paging in [".skip(", ".take("] {
            assert!(readable < list.find(paging).expect(paging), "{paging}");
        }
        let service = include_str!("service.rs");
        let service = service.split("#[cfg(test)]").next().expect("source");
        assert!(!service.contains("TableSummary"));
    }

    #[tokio::test]
    async fn describe_follows_capabilities_and_drops_unaddressable_columns() {
        let fake = Arc::new(Fake {
            resolves: AtomicUsize::new(0),
            listed: Mutex::new(None),
        });
        let (org, caller) = (OrgId::new("acme"), Principal::org(&OrgId::new("acme")));
        let missing = service(fake.clone())
            .describe(&org, &caller, &TableName::new("missing"))
            .await
            .expect_err("unknown");
        assert_eq!(missing.error, TableError::NotFound);
        assert!(missing.schema_revision.is_none());
        assert!(!missing.token_decoded);

        let described = service(fake.clone())
            .describe(&org, &caller, &TableName::new("items"))
            .await
            .expect("describe");
        let table = sample(&org, &TableName::new("items"));
        assert_eq!(described.caps, capabilities(&table));
        assert_eq!(
            described
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "name"]
        );
        for column in &described.columns {
            let decl = table
                .columns
                .iter()
                .find(|decl| decl.name.as_str() == column.name.as_str())
                .expect("column");
            assert_eq!(column.operators, column_operators(decl));
        }
        assert!(described.write_mode.is_none());
        assert_eq!(fake.resolves.load(Ordering::SeqCst), 2);
    }
}
