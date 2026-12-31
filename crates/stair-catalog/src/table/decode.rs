// SPDX-License-Identifier: Apache-2.0
//! Pure table decode (S4): fetched rows in, [`TableLookup`] out. No SQL, no
//! async. Every `Decode` defect of T3 is raised here, never hidden.
//!
//! Two steps. [`plan`] checks the LR and its version rows and picks the row
//! the read selects. The caller then fetches that row's definition and schema
//! and passes them to [`finish`].

use chrono::{DateTime, Utc};

use super::error::TableReadError;
use super::records::{non_zero, table_id, time, uuid};
use super::{
    Dependent, StairTable, TableDefinitionBody, TableIdentity, TableLookup, TableSelection,
    TableState,
};
use crate::{
    ChangeId, DefinitionRow, DefinitionVersion, FrozenSchema, LabelSlot, LrKind, OrgId,
    PublishedBinding, SchemaReadError, SchemaVersion, StoreError, TypedRefKind, Version,
};

/// `table_id, kind, state, deprecated_by`: the LR the read names.
pub(super) type LrRaw = (String, String, String, Option<String>);
/// `namespace, label, released`: every `table_label` row naming the LR.
pub(super) type LabelRaw = (String, String, bool);
/// `version, binding, committed_by, committed_at, schema_version`: every version row.
pub(super) type VersionRaw = (i64, String, String, String, Option<i64>);
/// `table_id, kind, version, definition_version, via`: one dependent, in SQL order.
pub(super) type DependentRaw = (String, String, i64, i64, String);

/// A version row, decoded but not yet fetched.
struct Row {
    version: Version,
    binding: PublishedBinding,
    committed_by: ChangeId,
    committed_at: DateTime<Utc>,
    schema_version: Option<SchemaVersion>,
}

/// The selected version row. The caller fetches its definition and schema
/// (`version`, `schema_version`) and passes the results to [`finish`].
impl Plan {
    fn done(lookup: TableLookup) -> Self {
        Self::Done(Box::new(lookup))
    }
}

pub(super) struct Read {
    pub(super) identity: TableIdentity,
    pub(super) version: Version,
    pub(super) is_latest: bool,
    pub(super) binding: PublishedBinding,
    pub(super) committed_by: ChangeId,
    pub(super) committed_at: DateTime<Utc>,
    pub(super) schema_version: Option<SchemaVersion>,
}

pub(super) enum Plan {
    Done(Box<TableLookup>),
    Read(Box<Read>),
}

/// Checks the LR and its version rows, and selects one row.
pub(super) fn plan(
    org: &OrgId,
    lr: LrRaw,
    labels: &[LabelRaw],
    versions: &[VersionRaw],
    at: TableSelection,
) -> Result<Plan, TableReadError> {
    let (id, kind, state, deprecated_by) = lr;
    let kind = LrKind::parse(&kind)?;
    if kind != LrKind::Table {
        return Ok(Plan::done(TableLookup::WrongKind(kind)));
    }
    let identity = TableIdentity {
        table_id: table_id(&id)?,
        org: org.clone(),
        label: label(labels)?,
        state: table_state(&state)?,
        deprecated_by: deprecated_by
            .as_deref()
            .map(|text| uuid(text).map(ChangeId))
            .transpose()?,
    };
    let rows = versions
        .iter()
        .cloned()
        .map(version_row)
        .collect::<Result<Vec<_>, _>>()?;
    let published = matches!(identity.state, TableState::Live | TableState::Retired);
    match (rows.is_empty(), published) {
        (true, true) => return Err(TableReadError::Decode("published lr without a version row")),
        (true, false) => return Ok(Plan::done(TableLookup::Unpublished(identity))),
        (false, false) => {
            return Err(TableReadError::Decode("unpublished lr with a version row"));
        }
        (false, true) => {}
    }
    let Some(highest) = highest_index(&rows) else {
        return Err(TableReadError::Decode("version row"));
    };
    if !state_fits_binding(identity.state, rows[highest].binding) {
        return Err(TableReadError::Decode("lr state vs version binding"));
    }
    let index = match at {
        TableSelection::Published => highest,
        TableSelection::Version(wanted) => {
            match rows.iter().position(|row| row.version.0 == wanted.0) {
                Some(index) => index,
                None => return Ok(Plan::done(TableLookup::NoSuchVersion(identity))),
            }
        }
    };
    let selected = rows
        .into_iter()
        .nth(index)
        .ok_or(TableReadError::Decode("version row"))?;
    Ok(Plan::Read(Box::new(Read {
        identity,
        version: selected.version,
        is_latest: index == highest,
        binding: selected.binding,
        committed_by: selected.committed_by,
        committed_at: selected.committed_at,
        schema_version: selected.schema_version,
    })))
}

/// Builds the answer once the selected row's definition and schema are
/// fetched. `schema` is `None` exactly when the row pins no schema.
pub(super) fn finish(
    read: Read,
    definition: Result<Option<DefinitionRow>, StoreError>,
    schema: Option<Result<Result<FrozenSchema, SchemaReadError>, StoreError>>,
) -> Result<TableLookup, TableReadError> {
    let definition = definition?.ok_or(TableReadError::Decode("definition missing"))?;
    let body = TableDefinitionBody::decode(&definition.body)?;
    let schema = schema.transpose()?;
    if schema.is_some() != read.schema_version.is_some() {
        return Err(TableReadError::Decode("schema version"));
    }
    let binding = read.binding;
    let table = StairTable {
        identity: read.identity,
        version: read.version,
        is_latest: read.is_latest,
        committed_by: read.committed_by,
        committed_at: read.committed_at,
        definition,
        body,
        schema_version: read.schema_version,
        schema,
    };
    match binding {
        PublishedBinding::Generation => Ok(TableLookup::Published(table)),
        PublishedBinding::Retired => Ok(TableLookup::Retired(table)),
        PublishedBinding::Execution => Err(TableReadError::Decode("table version binding")),
    }
}

/// Converts dependent rows, keeping the SQL order.
pub(super) fn dependents(rows: Vec<DependentRaw>) -> Result<Vec<Dependent>, TableReadError> {
    rows.into_iter().map(dependent).collect()
}

fn dependent(
    (id, kind, version, definition, via): DependentRaw,
) -> Result<Dependent, TableReadError> {
    Ok(Dependent {
        table_id: table_id(&id)?,
        kind: LrKind::parse(&kind)?,
        version: Version(non_zero(version)?),
        definition: DefinitionVersion(non_zero(definition)?),
        via: TypedRefKind::parse(&via)?,
    })
}

/// Zero or one unreleased label. Two is defect 1.
pub(crate) fn label(rows: &[LabelRaw]) -> Result<Option<LabelSlot>, TableReadError> {
    let mut unreleased = rows.iter().filter(|row| !row.2);
    let Some((namespace, label, _)) = unreleased.next() else {
        return Ok(None);
    };
    if unreleased.next().is_some() {
        return Err(TableReadError::Decode("two unreleased labels"));
    }
    Ok(Some(LabelSlot {
        namespace: namespace.clone(),
        label: label.clone(),
    }))
}

pub(crate) fn table_state(text: &str) -> Result<TableState, TableReadError> {
    match text {
        "Pending" => Ok(TableState::Pending),
        "Live" => Ok(TableState::Live),
        "Retired" => Ok(TableState::Retired),
        "Abandoned" => Ok(TableState::Abandoned),
        _ => Err(TableReadError::Decode("lr state")),
    }
}

/// Defect 5: a Table version row never binds `Execution`.
fn version_row(
    (version, binding, committed_by, committed_at, schema_version): VersionRaw,
) -> Result<Row, TableReadError> {
    let binding = PublishedBinding::parse(&binding)?;
    if binding == PublishedBinding::Execution {
        return Err(TableReadError::Decode("table version binding"));
    }
    Ok(Row {
        version: Version(non_zero(version)?),
        binding,
        committed_by: ChangeId(uuid(&committed_by)?),
        committed_at: time(&committed_at, "committed_at")?,
        schema_version: schema_version
            .map(|value| non_zero(value).map(SchemaVersion))
            .transpose()?,
    })
}

/// Defect 4: `Live` needs a generation, `Retired` needs a retirement, on the highest row.
fn state_fits_binding(state: TableState, highest: PublishedBinding) -> bool {
    matches!(
        (state, highest),
        (TableState::Live, PublishedBinding::Generation)
            | (TableState::Retired, PublishedBinding::Retired)
    )
}

fn highest_index(rows: &[Row]) -> Option<usize> {
    rows.iter()
        .enumerate()
        .max_by_key(|(_, row)| row.version.0)
        .map(|(index, _)| index)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;

    use uuid::Uuid;

    use super::*;
    use crate::table::records::definition_from as definition_row;
    use crate::{Digest, PgRelation, Physical, StoreError, TableId, TableKind};

    const LR: &str = "00000000-0000-0000-0000-000000000001";
    const CHANGE: &str = "00000000-0000-0000-0000-0000000000c1";
    const COMMITTED_AT: &str = "2026-10-22T00:00:00Z";

    fn org() -> OrgId {
        OrgId::new("org-a")
    }

    fn lr(kind: &str, state: &str) -> LrRaw {
        (LR.into(), kind.into(), state.into(), None)
    }

    fn version(number: i64, binding: &str) -> VersionRaw {
        (
            number,
            binding.into(),
            CHANGE.into(),
            COMMITTED_AT.into(),
            None,
        )
    }

    fn definition() -> DefinitionRow {
        let body = TableDefinitionBody {
            v: 1,
            kind: TableKind::Operational as i32,
            producer: 0,
            isolation: 0,
            postgres_replica: false,
            partition: None,
            physical: Some(Physical::Relation(PgRelation::default())),
        }
        .encode();
        DefinitionRow {
            table_id: TableId(Uuid::parse_str(LR).expect("fixture uuid")),
            version: DefinitionVersion(NonZeroU32::MIN),
            body_digest: Digest::of(&body),
            body,
            refs: Vec::new(),
            declaration: None,
        }
    }

    fn read_of(planned: Result<Plan, TableReadError>) -> Read {
        match planned.expect("plan succeeds") {
            Plan::Read(read) => *read,
            Plan::Done(lookup) => panic!("expected a read, got {lookup:?}"),
        }
    }

    fn done(planned: Result<Plan, TableReadError>) -> TableLookup {
        match planned.expect("plan succeeds") {
            Plan::Done(lookup) => *lookup,
            Plan::Read(_) => panic!("expected a finished lookup"),
        }
    }

    fn finish_ok(read: Read) -> TableLookup {
        finish(read, Ok(Some(definition())), None).expect("finish succeeds")
    }

    fn is_decode(result: Result<Plan, TableReadError>) -> bool {
        matches!(result, Err(TableReadError::Decode(_)))
    }

    #[test]
    fn live_table_publishes_its_only_generation_row() {
        let read = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[version(1, "Generation")],
            TableSelection::Published,
        ));

        let lookup = finish_ok(read);

        let TableLookup::Published(table) = lookup else {
            panic!("expected Published, got {lookup:?}");
        };
        assert_eq!(table.version.0.get(), 1);
        assert!(table.is_latest);
        assert!(table.schema.is_none());
        assert_eq!(table.etag(), None);
    }

    #[test]
    fn restore_keeps_an_old_retired_row_under_a_live_lr() {
        let versions = [version(1, "Retired"), version(2, "Generation")];
        let latest = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &versions,
            TableSelection::Published,
        ));
        assert_eq!(latest.version.0.get(), 2);
        assert!(latest.is_latest);

        let old = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &versions,
            TableSelection::Version(Version(NonZeroU32::MIN)),
        ));

        let lookup = finish_ok(old);
        let TableLookup::Retired(table) = lookup else {
            panic!("expected Retired for the old row, got {lookup:?}");
        };
        assert!(!table.is_latest);
    }

    #[test]
    fn pending_lr_without_rows_is_unpublished() {
        let lookup = done(plan(
            &org(),
            lr("Table", "Pending"),
            &[],
            &[],
            TableSelection::Published,
        ));
        assert!(matches!(lookup, TableLookup::Unpublished(_)));
    }

    #[test]
    fn a_source_lr_reads_wrong_kind() {
        let lookup = done(plan(
            &org(),
            lr("Source", "Live"),
            &[],
            &[version(1, "Generation")],
            TableSelection::Published,
        ));
        assert_eq!(lookup, TableLookup::WrongKind(LrKind::Source));
    }

    #[test]
    fn a_missing_version_number_reads_no_such_version() {
        let versions = [version(1, "Generation"), version(2, "Generation")];
        let lookup = done(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &versions,
            TableSelection::Version(Version(NonZeroU32::new(4).expect("nonzero"))),
        ));
        assert!(matches!(lookup, TableLookup::NoSuchVersion(_)));
    }

    #[test]
    fn defect_1_two_unreleased_labels_are_refused() {
        let labels: [LabelRaw; 2] = [
            ("ns".into(), "a".into(), false),
            ("ns".into(), "b".into(), false),
        ];
        let result = plan(
            &org(),
            lr("Table", "Live"),
            &labels,
            &[version(1, "Generation")],
            TableSelection::Published,
        );
        assert!(is_decode(result));
    }

    #[test]
    fn defect_1_control_one_unreleased_and_one_released_label_is_accepted() {
        let labels: [LabelRaw; 2] = [
            ("ns".into(), "old".into(), true),
            ("ns".into(), "new".into(), false),
        ];
        let read = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &labels,
            &[version(1, "Generation")],
            TableSelection::Published,
        ));
        assert_eq!(
            read.identity.label.map(|slot| slot.label),
            Some("new".into())
        );
    }

    #[test]
    fn defect_2_pending_lr_with_a_version_row_is_refused() {
        let result = plan(
            &org(),
            lr("Table", "Pending"),
            &[],
            &[version(1, "Generation")],
            TableSelection::Published,
        );
        assert!(is_decode(result));
    }

    #[test]
    fn defect_3_live_lr_without_a_version_row_is_refused() {
        let result = plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[],
            TableSelection::Published,
        );
        assert!(is_decode(result));
    }

    #[test]
    fn defect_4_live_lr_whose_highest_row_is_retired_is_refused() {
        let result = plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[version(1, "Generation"), version(2, "Retired")],
            TableSelection::Published,
        );
        assert!(is_decode(result));
    }

    #[test]
    fn defect_5_execution_binding_on_a_table_row_is_refused() {
        let result = plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[version(1, "Execution")],
            TableSelection::Published,
        );
        assert!(is_decode(result));
    }

    #[test]
    fn defect_7_missing_definition_row_is_refused() {
        let read = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[version(1, "Generation")],
            TableSelection::Published,
        ));
        let result = finish(read, Ok(None), None);
        assert!(matches!(result, Err(TableReadError::Decode(_))));
    }

    #[test]
    fn defect_7_definition_body_that_misses_its_digest_is_refused() {
        let body = b"tampered".to_vec();
        let fetched = definition_row(
            LR,
            1,
            (body, Digest::of(b"original").0.to_vec()),
            Vec::new(),
            None,
        )
        .map(Some);
        let read = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[version(1, "Generation")],
            TableSelection::Published,
        ));
        let result = finish(read, fetched, None);
        assert!(matches!(
            result,
            Err(TableReadError::Decode("definition digest"))
        ));
    }

    #[test]
    fn a_schema_version_without_its_schema_is_refused() {
        let mut row = version(1, "Generation");
        row.4 = Some(1);
        let read = read_of(plan(
            &org(),
            lr("Table", "Live"),
            &[],
            &[row],
            TableSelection::Published,
        ));
        let result = finish(read, Ok(Some(definition())), None);
        assert!(matches!(
            result,
            Err(TableReadError::Decode("schema version"))
        ));
    }

    #[test]
    fn authority_decode_errors_keep_their_label() {
        let mapped = TableReadError::from(StoreError::Defect("digest"));
        assert!(matches!(mapped, TableReadError::Decode("digest")));
    }

    #[test]
    fn dependents_keep_sql_order_and_parse_each_field() {
        let rows = vec![(LR.into(), "Job".into(), 3, 2, "TemporalSelection".into())];
        let dependents = dependents(rows).expect("parses");
        assert_eq!(dependents.len(), 1);
        assert_eq!(dependents[0].kind, LrKind::Job);
        assert_eq!(dependents[0].via, TypedRefKind::TemporalSelection);
        assert_eq!(dependents[0].version.0.get(), 3);
        assert_eq!(dependents[0].definition.0.get(), 2);
    }
}
