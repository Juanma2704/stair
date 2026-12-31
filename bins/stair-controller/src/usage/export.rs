// SPDX-License-Identifier: Apache-2.0
//! The edition seam (P20.1 D13, PD16): what an exporter is told once usage is folded.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{NaiveDate, Timelike};
use stair_bridge::table_sql::Statement;
use stair_catalog::{
    HourRow, LabelState, LrKind, TableCatalog, UsageError, UsageQuery, UsageStore,
};
use stair_usage::{OrgId, Timestamp};

use super::fold::HOUR;
use crate::config::OrgDbAdmin;
use crate::names::storage::operational_relation;
use crate::org::org_pg_config;

/// Why an export call failed. It carries no secret.
#[derive(Debug, thiserror::Error)]
#[error("usage export failed: {0}")]
pub struct ExportError(pub String);

/// An edition's exporter. Every call after [`start`](Self::start) follows a committed fold.
#[async_trait]
pub trait UsageExport: Send + Sync {
    /// Called once per serving generation, before any job, with the store and its fence epoch.
    async fn start(&self, store: Arc<dyn UsageStore>, epoch: i64) -> Result<(), ExportError>;

    /// Hands over the read handle on the org server (OQ-4 A). Called before every
    /// [`start`](Self::start); an exporter that reads no org table ignores it.
    fn org_read(&self, _read: Arc<dyn OrgRead>) {}

    /// `rows` are every org's totals for `hour`. The last hour of a pass also carries what that
    /// pass added to earlier hours: each such row keeps its own `hour` and holds the difference.
    /// A failed hour is not offered again; the store still holds its totals.
    async fn hour_closed(&self, hour: Timestamp, rows: &[HourRow]) -> Result<(), ExportError>;

    /// The last hour of `day` has been folded.
    async fn day_closed(&self, day: NaiveDate) -> Result<(), ExportError>;
}

/// Tells `export` each hour in `hours`, with the rows the store now holds for it.
pub(super) async fn announce(
    export: &dyn UsageExport,
    store: &dyn UsageStore,
    orgs: &BTreeSet<OrgId>,
    hours: Range<Timestamp>,
    mut late: Vec<HourRow>,
) -> Result<(), UsageError> {
    let mut rows_by_hour = BTreeMap::<Timestamp, Vec<HourRow>>::new();
    for org in orgs {
        let query = UsageQuery {
            org: org.clone(),
            from: hours.start,
            to: hours.end,
            unit: None,
        };
        for row in store.hours(&query).await? {
            rows_by_hour.entry(row.hour).or_default().push(row);
        }
    }
    let mut hour = hours.start;
    while hour < hours.end {
        let mut rows = rows_by_hour.remove(&hour).unwrap_or_default();
        if hour + HOUR >= hours.end {
            rows.append(&mut late);
        }
        if let Err(error) = export.hour_closed(hour, &rows).await {
            tracing::error!(%hour, %error, "usage hour not exported");
        }
        if hour.hour() == 23
            && let Err(error) = export.day_closed(hour.date_naive()).await
        {
            tracing::error!(%hour, %error, "usage day not exported");
        }
        hour += HOUR;
    }
    Ok(())
}

/// Reads one org's Operational table through the controller's owning role. The exporter opens no
/// connection of its own (P20.1 OQ-4 A).
#[async_trait]
pub trait OrgRead: Send + Sync {
    /// Every row of table `table` of `org` as a JSON array of objects holding `columns`.
    async fn rows(&self, org: &str, table: &str, columns: &[&str]) -> Result<String, ExportError>;
}

pub(crate) struct OrgReadPool {
    pub(crate) pg: Option<OrgDbAdmin>,
    pub(crate) tables: Arc<dyn TableCatalog>,
}

fn is_column_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

#[async_trait]
impl OrgRead for OrgReadPool {
    async fn rows(&self, org: &str, table: &str, columns: &[&str]) -> Result<String, ExportError> {
        let failed = |why: &str| ExportError(format!("org read: {why}"));
        let pg = self.pg.as_ref().ok_or_else(|| failed("no org server"))?;
        if columns.is_empty() || !columns.iter().all(|column| is_column_name(column)) {
            return Err(failed("column name"));
        }
        let org = stair_catalog::OrgId::new(org.to_owned());
        let labels = self
            .tables
            .org_labels(&org)
            .await
            .map_err(|_| failed("table labels unread"))?;
        let id = labels
            .into_iter()
            .find_map(|row| match row.state {
                LabelState::Live {
                    table_id,
                    kind: LrKind::Table,
                    ..
                } if row.slot.label == table => Some(table_id),
                _ => None,
            })
            .ok_or_else(|| failed("table not found"))?;
        let relation = operational_relation(id);
        let fields = columns
            .iter()
            .map(|column| format!("'{column}', \"{column}\""))
            .collect::<Vec<_>>()
            .join(", ");
        // Schema and table come from a table id; the columns passed `is_column_name`.
        let sql = format!(
            "SELECT coalesce(json_agg(json_build_object({fields})), '[]')::text \
             FROM \"{}\".\"{}\"",
            relation.schema.as_str(),
            relation.table.as_str()
        );
        let mut session = org_pg_config(pg, &org)
            .map_err(|_| failed("org config"))?
            .connect_provisioned()
            .await
            .map_err(|_| failed("connect"))?;
        let row = session
            .query_row_text(&Statement::rendered(sql, Vec::new()))
            .await;
        session.close().await;
        row.map_err(|_| failed("query"))?
            .into_iter()
            .next()
            .flatten()
            .ok_or_else(|| failed("no value"))
    }
}
