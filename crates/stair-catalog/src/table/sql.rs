// SPDX-License-Identifier: Apache-2.0
//! CG1 over SQL: each table read is one `Mode::Read` transition. The statements
//! only fetch typed tuples; [`super::decode`] decides every answer.

use async_trait::async_trait;

use super::decode::{self, Plan, Read};
use super::records::{
    LABELS as ORG_LABELS, LabelRaw as OrgLabelRaw, definition as stored_definition,
    labels as org_label_rows, schema as stored_schema,
};
use super::{Dependent, TableLookup, TableReadError, TableSelection};
use crate::LabelRow as OrgLabel;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::{DefinitionRow, FrozenSchema, OrgId, SchemaReadError, StoreError};

/// `table_id, kind, state, deprecated_by`.
pub(crate) type LrRow = decode::LrRaw;
/// `namespace, label, released`.
pub(crate) type LabelRow = decode::LabelRaw;
/// `version, binding, committed_by, committed_at, schema_version`.
pub(crate) type VersionRow = decode::VersionRaw;
/// `table_id, kind, version, definition_version, via`.
pub(crate) type DependentRow = decode::DependentRaw;

/// `table_id` and its kind, state and retirement, when the LR exists in `org`.
pub(crate) const LR_ROW: &str = "SELECT table_id, kind, state, deprecated_by \
     FROM stair_table WHERE table_id = $1 AND org = $2";
/// Every `table_label` row naming the LR, released or not.
pub(crate) const LABELS: &str = "SELECT namespace, label, released_at IS NOT NULL \
     FROM table_label WHERE table_id = $1 ORDER BY namespace, label";
/// The highest version row of the LR. Published is chosen only here.
pub(crate) const LATEST_VERSION: &str = "SELECT version, binding, change_id, committed_at, \
     schema_version FROM table_version WHERE table_id = $1 ORDER BY version DESC LIMIT 1";
/// Exactly one version row of the LR.
pub(crate) const VERSION_AT: &str = "SELECT version, binding, change_id, committed_at, \
     schema_version FROM table_version WHERE table_id = $1 AND version = $2";
/// Same-org, non-retired dependents of `$2`'s target, from each one's highest
/// definition row (CG3). `via` is the stored text; order is decided here.
pub(crate) const DEPENDENTS: &str = "SELECT DISTINCT r.table_id, l.kind, v.version, \
     v.definition_version, r.kind \
     FROM definition_ref r \
     JOIN stair_table t ON t.table_id = r.target_lr AND t.org = $2 \
     JOIN stair_table l ON l.table_id = r.table_id AND l.org = $2 \
     JOIN table_version v ON v.table_id = r.table_id AND v.definition_version = r.definition_version \
     WHERE r.target_lr = $1 AND v.binding <> 'Retired' \
       AND v.version = (SELECT MAX(m.version) FROM table_version m WHERE m.table_id = r.table_id) \
     ORDER BY r.table_id, r.kind";
/// The definition version the selected version row binds.
pub(crate) const DEFINITION_VERSION_OF: &str = "SELECT definition_version FROM table_version \
     WHERE table_id = $1 AND version = $2";

/// What the fetched rows decide before the definition and schema are read.
pub(crate) enum Step {
    Done(Box<TableLookup>),
    Read(Selection),
}

/// The selected version row, waiting for its definition and schema.
pub(crate) struct Selection(Read);

impl Selection {
    pub(crate) fn version(&self) -> i64 {
        i64::from(self.0.version.0.get())
    }

    pub(crate) fn schema_version(&self) -> Option<i64> {
        self.0.schema_version.map(|v| i64::from(v.0.get()))
    }
}

pub(crate) fn plan_step(
    org: &OrgId,
    lr: LrRow,
    labels: &[LabelRow],
    versions: &[VersionRow],
    at: TableSelection,
) -> Result<Step, TableReadError> {
    Ok(match decode::plan(org, lr, labels, versions, at)? {
        Plan::Done(lookup) => Step::Done(lookup),
        Plan::Read(read) => Step::Read(Selection(*read)),
    })
}

pub(crate) fn answer(
    selection: Selection,
    definition: Result<Option<DefinitionRow>, StoreError>,
    schema: Option<Result<Result<FrozenSchema, SchemaReadError>, StoreError>>,
) -> Result<TableLookup, TableReadError> {
    decode::finish(selection.0, definition, schema)
}

/// One table by `(org, lr)` (CG1).
pub(crate) struct ReadTable {
    pub(crate) org: OrgId,
    pub(crate) lr: String,
    pub(crate) at: TableSelection,
}

/// Dependents of one LR (CG3).
pub(crate) struct ReadDependents {
    pub(crate) org: String,
    pub(crate) lr: String,
}

/// Every unreleased label of an org, outside T0 (PD16: rows, no matching).
pub(crate) struct ReadOrgLabels {
    pub(crate) org: String,
}

#[async_trait]
impl Transition for ReadOrgLabels {
    type Out = Result<Vec<OrgLabel>, TableReadError>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let raw = tx
            .all::<OrgLabelRaw>(ORG_LABELS, &[Arg::Text(&self.org)])
            .await?;
        Ok(Ok(org_label_rows(raw)?))
    }
}

#[async_trait]
impl Transition for ReadTable {
    type Out = Result<TableLookup, TableReadError>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        read_table(tx, &self.org, &self.lr, self.at).await
    }
}

#[async_trait]
impl Transition for ReadDependents {
    type Out = Result<Vec<Dependent>, TableReadError>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let found = tx
            .all::<DependentRow>(DEPENDENTS, &[Arg::Text(&self.lr), Arg::Text(&self.org)])
            .await?;
        Ok(dependents_answer(found))
    }
}

/// One table read. The inner result is the answer; the outer error is the store's.
async fn read_table(
    tx: &mut Tx<'_>,
    org: &OrgId,
    lr: &str,
    at: TableSelection,
) -> Result<Result<TableLookup, TableReadError>, StoreError> {
    let org_text = org.as_str();
    let Some(lr_row) = tx
        .one::<LrRow>(LR_ROW, &[Arg::Text(lr), Arg::Text(org_text)])
        .await?
    else {
        return Ok(Ok(TableLookup::Absent));
    };
    let labels = tx.all::<LabelRow>(LABELS, &[Arg::Text(lr)]).await?;
    let latest = tx
        .one::<VersionRow>(LATEST_VERSION, &[Arg::Text(lr)])
        .await?;
    let wanted = match at {
        TableSelection::Published => None,
        TableSelection::Version(version) => {
            tx.one::<VersionRow>(
                VERSION_AT,
                &[Arg::Text(lr), Arg::Int(i64::from(version.0.get()))],
            )
            .await?
        }
    };
    let mut versions: Vec<VersionRow> = latest.into_iter().collect();
    if let Some(wanted) = wanted
        && versions.iter().all(|known| known.0 != wanted.0)
    {
        versions.push(wanted);
    }
    let selection = match plan_step(org, lr_row, &labels, &versions, at) {
        Ok(Step::Done(lookup)) => return Ok(Ok(*lookup)),
        Ok(Step::Read(selection)) => selection,
        Err(error) => return Ok(Err(error)),
    };
    let Some((definition_version,)) = tx
        .one::<(i64,)>(
            DEFINITION_VERSION_OF,
            &[Arg::Text(lr), Arg::Int(selection.version())],
        )
        .await?
    else {
        return Ok(Err(TableReadError::Decode("version row")));
    };
    let definition = stored_definition(tx, lr, definition_version).await;
    let schema = match selection.schema_version() {
        Some(version) => Some(stored_schema(tx, lr, version).await),
        None => None,
    };
    Ok(answer(selection, definition, schema))
}

/// Converts the fetched dependent rows in SQL order.
pub(crate) fn dependents_answer(rows: Vec<DependentRow>) -> Result<Vec<Dependent>, TableReadError> {
    decode::dependents(rows)
}
