// SPDX-License-Identifier: Apache-2.0
//! S2 history fixtures: raw rows in FK order over a SQLite connection. Reads
//! only. Production code writes none of these rows (P7.16a S6 owns that).
//!
//! S3 (ticket 10): the `Event` generator, the `Loader` that writes only the
//! events the model accepts, and `Model`, the oracle for P1–P12. `Model` reads
//! only the event list and shares no code with `table/decode.rs` or `table/sql.rs`.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use proptest::prelude::*;
use sqlx::Connection;
use sqlx::query;
use sqlx::{PgConnection, SqliteConnection};
use stair_catalog::{
    BODY_VERSION, CatalogStoreBackend, CatalogUrl, ColdProjection, ColumnId, ColumnLabel,
    DefinitionVersion, Dependent, DerivationOrigin, DerivationRoute, Digest, FrozenColumn,
    FrozenSchema, FrozenType, LrKind, ParsePresence, PgRelation, Physical, RowClass, SchemaVersion,
    SqlJobSpecStore, StoreOptions, TableDefinitionBody, TableId, TableIdentity, TableKind,
    TableLookup, TableMeta, TablePlacement, TableSelection, TableState, TypedRefKind, Version,
};
use uuid::Uuid;

pub const ORG: &str = "acme";
pub const T0: &str = "2026-10-22T10:00:00Z";

/// Schema revision format of the payload written by [`History::schema`].
pub const FORMAT: i16 = 1;

pub fn uuid(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// One accepted attempt and its change: the parents of every version row.
pub struct Accepted {
    pub attempt: String,
    pub change: String,
}

/// One connection, either backend. Fixtures run the same SQL on both.
pub enum Raw {
    Sqlite(SqliteConnection),
    Pg(PgConnection),
}

/// Runs one fixture write on the connection held by `$this`.
macro_rules! exec {
    ($this:ident, $what:literal, $query:expr) => {
        match &mut $this.raw {
            Raw::Sqlite(c) => {
                ($query).execute(c).await.expect($what);
            }
            Raw::Pg(c) => {
                ($query).execute(c).await.expect($what);
            }
        }
    };
}

/// Tables a PostgreSQL fixture run empties before its first write.
pub const AUTHORITY_TABLES: &str = "authority_hold, footprint, definition_ref, change_obligation, \
     table_version, schema_revision, declared_schema, definition_version, change_member, \
     change_record, table_label, stair_table, authority_document, attempt_closure, attempt, \
     org_admission, resource";

pub struct History {
    raw: Raw,
    next: u128,
    org: String,
}

impl History {
    pub fn new(conn: SqliteConnection) -> Self {
        Self::from_raw(Raw::Sqlite(conn))
    }

    pub fn pg(conn: PgConnection) -> Self {
        Self::from_raw(Raw::Pg(conn))
    }

    fn from_raw(raw: Raw) -> Self {
        Self {
            raw,
            next: 1 << 64,
            org: ORG.to_owned(),
        }
    }

    /// Rows written from here belong to `org` (ticket 10: multi-org histories).
    pub fn in_org(&mut self, org: &str) {
        self.org = org.to_owned();
    }

    fn fresh(&mut self) -> Uuid {
        self.next += 1;
        Uuid::from_u128(self.next)
    }

    /// Accepted attempt plus its committed change.
    pub async fn accepted(&mut self) -> Accepted {
        let attempt = self.fresh().to_string();
        let change = self.fresh().to_string();
        let proposal = self.fresh().to_string();
        let empty: &[u8] = &[];
        exec!(
            self,
            "insert attempt",
            query(
                "INSERT INTO attempt (attempt_id, org, proposal_id, request_digest, attempt_key, \
                 input, disposition, admission_refusal, baseline, previews, received_at, submitted_by) \
                 VALUES ($1, $2, $3, $4, $5, $6, 'Accepted', NULL, $7, $8, $9, 'fixture')",
            )
            .bind(&attempt)
            .bind(self.org.as_str())
            .bind(&proposal)
            .bind(empty)
            .bind(empty)
            .bind(empty)
            .bind(empty)
            .bind(empty)
            .bind(T0)
        );
        let zero: &[u8] = &[0];
        exec!(
            self,
            "insert change",
            query(
                "INSERT INTO change_record (change_id, org, attempt_id, group_key, freeze_digest, \
                 origin, status, opened_at, closed_at, impact) \
                 VALUES ($1, $2, $3, $4, $5, 'fixture', 'COMMITTED', $6, $6, $7)",
            )
            .bind(&change)
            .bind(self.org.as_str())
            .bind(&attempt)
            .bind(zero)
            .bind(empty)
            .bind(T0)
            .bind(empty)
        );
        Accepted { attempt, change }
    }

    /// One `stair_table` row. Ids are the test's `u128` numbers.
    pub async fn lr(&mut self, n: u128, kind: &str, state: &str, deprecated_by: Option<&str>) {
        exec!(
            self,
            "insert stair_table",
            query(
                "INSERT INTO stair_table (table_id, org, kind, state, deprecated_by) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(uuid(n).to_string())
            .bind(self.org.as_str())
            .bind(kind)
            .bind(state)
            .bind(deprecated_by)
        );
    }

    /// An unreleased reservation: no `table_id` yet.
    pub async fn reserved_label(&mut self, owner: &Accepted, label: &str) {
        let zero: &[u8] = &[0];
        exec!(
            self,
            "insert reserved table_label",
            query(
                "INSERT INTO table_label (org, namespace, label, owner_attempt, declaration_key) \
                 VALUES ($1, 'ns', $2, $3, $4)",
            )
            .bind(self.org.as_str())
            .bind(label)
            .bind(&owner.attempt)
            .bind(zero)
        );
    }

    /// One `table_label` row. `released` sets `released_at`.
    pub async fn label(&mut self, owner: &Accepted, n: u128, label: &str, released: bool) {
        let zero: &[u8] = &[0];
        exec!(
            self,
            "insert table_label",
            query(
                "INSERT INTO table_label (org, namespace, label, owner_attempt, declaration_key, table_id, \
                 released_at) VALUES ($1, 'ns', $2, $3, $4, $5, $6)",
            )
            .bind(self.org.as_str())
            .bind(label)
            .bind(&owner.attempt)
            .bind(zero)
            .bind(uuid(n).to_string())
            .bind(released.then_some(T0))
        );
    }

    /// A definition version with its digest as given. Honest rows use
    /// [`History::definition`].
    pub async fn definition_raw(
        &mut self,
        n: u128,
        version: i64,
        change: &str,
        body: &[u8],
        digest: &[u8],
    ) {
        exec!(
            self,
            "insert definition_version",
            query(
                "INSERT INTO definition_version (table_id, definition_version, kind, body, body_digest, \
                 base_definition_version, accepted_by_change, accepted_at) \
                 VALUES ($1, $2, 'Table', $3, $4, NULL, $5, $6)",
            )
            .bind(uuid(n).to_string())
            .bind(version)
            .bind(body)
            .bind(digest)
            .bind(change)
            .bind(T0)
        );
    }

    /// A definition version whose stored digest matches its body.
    pub async fn definition(&mut self, n: u128, version: i64, change: &str) {
        let body = TableDefinitionBody {
            v: BODY_VERSION,
            kind: TableKind::Operational as i32,
            producer: 0,
            isolation: 0,
            postgres_replica: false,
            partition: None,
            physical: Some(Physical::Relation(PgRelation {
                schema: "public".into(),
                table: format!("t{n}v{version}"),
            })),
        }
        .encode();
        let digest = Digest::of(&body).0.to_vec();
        self.definition_raw(n, version, change, &body, &digest)
            .await;
    }

    /// One outgoing reference of a definition version, at position `ord`.
    pub async fn reference(&mut self, n: u128, version: i64, ord: i64, kind: &str, target: u128) {
        let empty: &[u8] = &[];
        exec!(
            self,
            "insert definition_ref",
            query(
                "INSERT INTO definition_ref (table_id, definition_version, ord, kind, target_lr, detail) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(uuid(n).to_string())
            .bind(version)
            .bind(ord)
            .bind(kind)
            .bind(uuid(target).to_string())
            .bind(empty)
        );
    }

    /// A schema revision row with its payload and digest as given.
    pub async fn schema_raw(
        &mut self,
        n: u128,
        version: i64,
        change: &str,
        format: i16,
        (payload, digest): (&[u8], &[u8]),
        max_column_id: i64,
    ) {
        exec!(
            self,
            "insert schema_revision",
            query(
                "INSERT INTO schema_revision (table_id, schema_version, format, frozen_schema, \
                 payload_digest, max_column_id, base_schema_version, created_by_change) \
                 VALUES ($1, $2, $3, $4, $5, $6, NULL, $7)",
            )
            .bind(uuid(n).to_string())
            .bind(version)
            .bind(format)
            .bind(payload)
            .bind(digest)
            .bind(max_column_id)
            .bind(change)
        );
    }

    /// A valid schema revision for `(n, version)`.
    pub async fn schema(&mut self, n: u128, version: i64, change: &str) {
        let (payload, digest) = schema_payload(n, version);
        self.schema_raw(n, version, change, FORMAT, (&payload, &digest), 1)
            .await;
    }

    /// One `table_version` row. `schema_version` `None` pins no schema.
    pub async fn version(
        &mut self,
        n: u128,
        version: i64,
        accepted: &Accepted,
        binding: &str,
        definition_version: i64,
        schema_version: Option<i64>,
    ) {
        let empty: &[u8] = &[];
        exec!(
            self,
            "insert table_version",
            query(
                "INSERT INTO table_version (table_id, version, change_id, action, binding, \
                 definition_version, schema_version, base_version, operation, plan_parameters, \
                 actor, attempt, effect_metrics, committed_at) \
                 VALUES ($1, $2, $3, 'fixture', $4, $5, $6, NULL, 'fixture', $7, 'fixture', $8, \
                 NULL, $9)",
            )
            .bind(uuid(n).to_string())
            .bind(version)
            .bind(&accepted.change)
            .bind(binding)
            .bind(definition_version)
            .bind(schema_version)
            .bind(empty)
            .bind(&accepted.attempt)
            .bind(T0)
        );
    }

    /// A Table with one honest row per `(version, binding)`. Each row has its
    /// own change, definition version and schema revision of the same number.
    pub async fn table(&mut self, n: u128, state: &str, rows: &[(i64, &str)]) {
        self.lr(n, "Table", state, None).await;
        for &(version, binding) in rows {
            let accepted = self.accepted().await;
            self.definition(n, version, &accepted.change).await;
            self.schema(n, version, &accepted.change).await;
            self.version(n, version, &accepted, binding, version, Some(version))
                .await;
        }
    }

    /// Moves an LR into `org` after it was written (cross-org fixtures).
    pub async fn set_lr_org(&mut self, n: u128, org: &str) {
        exec!(
            self,
            "move stair_table",
            query("UPDATE stair_table SET org = $1 WHERE table_id = $2")
                .bind(org)
                .bind(uuid(n).to_string())
        );
    }

    /// Writes the lifecycle state of an LR (AUTH-2).
    pub async fn set_state(&mut self, n: u128, state: &str) {
        exec!(
            self,
            "set state",
            query("UPDATE stair_table SET state = $1 WHERE table_id = $2")
                .bind(state)
                .bind(uuid(n).to_string())
        );
    }

    /// Sets `released_at` on the LR's unreleased label row.
    pub async fn release_label(&mut self, n: u128, released_at: &str) {
        exec!(
            self,
            "release label",
            query("UPDATE table_label SET released_at = $1 WHERE table_id = $2 AND released_at IS NULL",)
                .bind(released_at)
                .bind(uuid(n).to_string())
        );
    }
}

/// A valid V1 schema payload for `(n, version)` and its SHA-256 digest.
pub fn schema_payload(n: u128, version: i64) -> (Vec<u8>, Vec<u8>) {
    let schema_version = SchemaVersion(NonZeroU32::new(version as u32).expect("non-zero"));
    let schema = FrozenSchema {
        table_id: TableId(uuid(n)),
        schema_version,
        base_schema_version: None,
        max_column_id: ColumnId(1),
        columns: vec![FrozenColumn {
            id: ColumnId(1),
            name: ColumnLabel("id".to_owned()),
            ty: FrozenType::Bigint,
            nullable: true,
            parse_presence: None::<ParsePresence>,
            position: Some(1),
            added_in: schema_version,
            dropped_in: None,
            retyped_from: None,
            type_history: vec![],
            cold: ColdProjection::Mapped,
        }],
        table: TableMeta {
            class: RowClass::Append,
            placement: TablePlacement::HotOnly,
            key: vec![],
            upsert: vec![],
            record_id_inputs: vec![],
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Fixed,
            engine: None,
            evidence: None,
            inputs: vec![],
            temporal: None,
        },
    };
    let payload = schema.encode();
    let digest = Digest::of(&payload).0.to_vec();
    (payload, digest)
}

// ---------------------------------------------------------------------------
// S3 (ticket 10): events, generator, loader, model.
// ---------------------------------------------------------------------------

pub const MAX_ORGS: usize = 4;
pub const MAX_LRS_PER_ORG: usize = 6;
pub const MAX_RANDOM_EVENTS: usize = 60;
/// Labels are unique per org by position, so every `Mint` applies.
pub const LABELS: usize = MAX_LRS_PER_ORG;
pub const NAMESPACE: &str = "ns";

static DB_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn org_name(org: usize) -> String {
    format!("org-{org}")
}

/// LR `slot` (0-based, in event order) has the id `slot + 1`.
pub fn lr_uuid(slot: usize) -> Uuid {
    uuid(slot as u128 + 1)
}

pub fn label_name(label: usize) -> String {
    format!("t{label}")
}

/// Which version row a read selects. Mirrors `TableSelection` for the oracle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pick {
    Published,
    Version(u32),
}

impl Pick {
    pub fn selection(self) -> TableSelection {
        match self {
            Pick::Published => TableSelection::Published,
            Pick::Version(v) => {
                TableSelection::Version(Version(NonZeroU32::new(v).expect("non-zero version")))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RefKind {
    StoredRef,
    Edge,
    TemporalSelection,
}

impl RefKind {
    pub fn text(self) -> &'static str {
        match self {
            RefKind::StoredRef => "StoredRef",
            RefKind::Edge => "Edge",
            RefKind::TemporalSelection => "TemporalSelection",
        }
    }

    fn typed(self) -> TypedRefKind {
        match self {
            RefKind::StoredRef => TypedRefKind::StoredRef,
            RefKind::Edge => TypedRefKind::Edge,
            RefKind::TemporalSelection => TypedRefKind::TemporalSelection,
        }
    }
}

/// One history step. LR and definition indices are reduced modulo the count
/// that exists when the event applies, so any value is a valid choice.
#[derive(Debug, Clone)]
pub enum Event {
    /// Declares an LR in `org`. A Table starts `Pending`; a Source starts `Live`.
    Mint {
        org: usize,
        table: bool,
        label: Option<usize>,
    },
    /// A new definition version with refs to any LR, in any org.
    Define {
        lr: usize,
        refs: Vec<(usize, RefKind)>,
    },
    /// A new schema revision.
    Reschema { lr: usize },
    /// A version row naming any definition and any schema revision (or none).
    Commit {
        lr: usize,
        definition: usize,
        schema: Option<usize>,
    },
    /// A version row bound `Retired`; state `Retired`.
    Retire {
        lr: usize,
        definition: usize,
        schema: Option<usize>,
    },
    /// A `Generation` row after `Retire`; state `Live`.
    Restore {
        lr: usize,
        definition: usize,
        schema: Option<usize>,
    },
    /// `Pending` → `Abandoned`.
    Abandon { lr: usize },
    /// Sets `released_at` on the LR's unreleased label row.
    ReleaseLabel { lr: usize },
    /// A new Table LR, new `table_id`, holding a label released earlier in the org.
    Redeclare { lr: usize, label: usize },
}

/// Concrete writes that one accepted event produces. Numbers are DB values.
#[derive(Debug, Clone)]
pub enum Action {
    Mint {
        slot: usize,
        org: usize,
        table: bool,
        label: Option<usize>,
        state: TableState,
    },
    Define {
        slot: usize,
        version: i64,
        refs: Vec<(usize, RefKind)>,
    },
    Reschema {
        slot: usize,
        version: i64,
    },
    Version {
        slot: usize,
        row: i64,
        retired: bool,
        definition: i64,
        schema: Option<i64>,
        state: TableState,
    },
    SetState {
        slot: usize,
        state: TableState,
    },
    ReleaseLabel {
        slot: usize,
    },
}

pub fn state_text(state: TableState) -> &'static str {
    match state {
        TableState::Pending => "Pending",
        TableState::Live => "Live",
        TableState::Retired => "Retired",
        TableState::Abandoned => "Abandoned",
    }
}

#[derive(Debug, Clone, Copy)]
struct Row {
    definition: usize,
    schema: Option<usize>,
    retired: bool,
}

#[derive(Debug, Clone)]
struct ModelLr {
    org: usize,
    table: bool,
    state: TableState,
    /// `(label index, released)`.
    label: Option<(usize, bool)>,
    definitions: Vec<Vec<(usize, RefKind)>>,
    schemas: usize,
    rows: Vec<Row>,
}

impl ModelLr {
    fn new(org: usize, table: bool, label: Option<(usize, bool)>) -> Self {
        Self {
            org,
            table,
            state: if table {
                TableState::Pending
            } else {
                TableState::Live
            },
            label,
            definitions: vec![],
            schemas: 0,
            rows: vec![],
        }
    }

    fn label_text(&self) -> Option<String> {
        match self.label {
            Some((label, false)) => Some(format!("{NAMESPACE}/{}", label_name(label))),
            _ => None,
        }
    }

    fn identity(&self, variant: Variant) -> Summary {
        Summary {
            state: Some(self.state),
            label: self.label_text(),
            ..Summary::blank(variant)
        }
    }
}

/// The variant a read returned. One per `TableLookup` arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Variant {
    Absent,
    WrongKind,
    Unpublished,
    NoSuchVersion,
    Published,
    Retired,
}

/// Comparable view of a `TableLookup`, shared by the store and the oracle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Summary {
    pub variant: Variant,
    pub version: Option<u32>,
    pub latest: bool,
    pub definition: Option<u32>,
    pub schema_version: Option<u32>,
    pub state: Option<TableState>,
    /// `namespace/label` of the unreleased label row.
    pub label: Option<String>,
}

impl Summary {
    pub fn blank(variant: Variant) -> Self {
        Self {
            variant,
            version: None,
            latest: false,
            definition: None,
            schema_version: None,
            state: None,
            label: None,
        }
    }

    pub fn without_label(&self) -> Self {
        Self {
            label: None,
            ..self.clone()
        }
    }
}

fn with_identity(summary: Summary, identity: &TableIdentity) -> Summary {
    Summary {
        state: Some(identity.state),
        label: identity
            .label
            .as_ref()
            .map(|slot| format!("{}/{}", slot.namespace, slot.label)),
        ..summary
    }
}

/// Maps a store answer onto the comparable view.
pub fn observe(lookup: &TableLookup) -> Summary {
    match lookup {
        TableLookup::Absent => Summary::blank(Variant::Absent),
        TableLookup::WrongKind(_) => Summary::blank(Variant::WrongKind),
        TableLookup::Unpublished(id) => with_identity(Summary::blank(Variant::Unpublished), id),
        TableLookup::NoSuchVersion(id) => with_identity(Summary::blank(Variant::NoSuchVersion), id),
        TableLookup::Published(t) => observe_table(Variant::Published, t),
        TableLookup::Retired(t) => observe_table(Variant::Retired, t),
    }
}

fn observe_table(variant: Variant, t: &stair_catalog::StairTable) -> Summary {
    let summary = Summary {
        variant,
        version: Some(t.version.0.get()),
        latest: t.is_latest,
        definition: Some(t.definition.version.0.get()),
        schema_version: t.schema_version.map(|s| s.0.get()),
        ..Summary::blank(variant)
    };
    with_identity(summary, &t.identity)
}

/// Writes that fail to match the rules are not generated: `resolve` returns
/// `None` and the loader writes nothing for that event.
#[derive(Debug, Default)]
pub struct Model {
    lrs: Vec<ModelLr>,
}

impl Model {
    pub fn len(&self) -> usize {
        self.lrs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lrs.is_empty()
    }

    pub fn org_of(&self, slot: usize) -> usize {
        self.lrs[slot].org
    }

    pub fn is_table(&self, slot: usize) -> bool {
        self.lrs[slot].table
    }

    /// Number of version rows of `slot`.
    pub fn rows_len(&self, slot: usize) -> usize {
        self.lrs[slot].rows.len()
    }

    /// `(definition index, schema index)` of every version row, in order.
    pub fn committed(&self, slot: usize) -> Vec<(usize, Option<usize>)> {
        self.lrs[slot]
            .rows
            .iter()
            .map(|row| (row.definition, row.schema))
            .collect()
    }

    fn slot_of(&self, index: usize) -> Option<usize> {
        (!self.lrs.is_empty()).then(|| index % self.lrs.len())
    }

    /// The model's answer for `(org, slot)` under `at`.
    pub fn lookup(&self, org: usize, slot: usize, at: Pick) -> Summary {
        let Some(lr) = self.lrs.get(slot).filter(|lr| lr.org == org) else {
            return Summary::blank(Variant::Absent);
        };
        if !lr.table {
            return Summary::blank(Variant::WrongKind);
        }
        let last = lr.rows.len().checked_sub(1);
        // Program decision table: Pending/Abandoned with no rows is Unpublished
        // before the selection step, whatever `at` names.
        match (at, last) {
            (_, None) => lr.identity(Variant::Unpublished),
            (Pick::Version(v), Some(_)) if v == 0 || v as usize > lr.rows.len() => {
                lr.identity(Variant::NoSuchVersion)
            }
            (pick, Some(last)) => {
                let index = match pick {
                    Pick::Published => last,
                    Pick::Version(v) => v as usize - 1,
                };
                let row = lr.rows[index];
                let variant = if row.retired {
                    Variant::Retired
                } else {
                    Variant::Published
                };
                Summary {
                    version: Some(index as u32 + 1),
                    latest: index == last,
                    definition: Some(row.definition as u32 + 1),
                    schema_version: row.schema.map(|s| s as u32 + 1),
                    ..lr.identity(variant)
                }
            }
        }
    }

    /// Same-org LRs whose highest version row names a definition that refs
    /// `target`, not `Retired`. Ordered by `table_id` text, then `via` text.
    pub fn dependents(&self, org: usize, target: usize) -> Vec<Dependent> {
        let Some(target_lr) = self.lrs.get(target) else {
            return vec![];
        };
        if target_lr.org != org {
            return vec![];
        }
        let mut found: Vec<(String, &'static str, Dependent)> = vec![];
        for (slot, lr) in self.lrs.iter().enumerate().filter(|(_, lr)| lr.org == org) {
            let Some(last) = lr.rows.last().filter(|row| !row.retired) else {
                continue;
            };
            let vias: BTreeMap<&'static str, RefKind> = lr.definitions[last.definition]
                .iter()
                .filter(|(to, _)| *to == target)
                .map(|(_, kind)| (kind.text(), *kind))
                .collect();
            for (text, kind) in vias {
                found.push((
                    lr_uuid(slot).to_string(),
                    text,
                    Dependent {
                        table_id: TableId(lr_uuid(slot)),
                        kind: LrKind::Table,
                        version: version_of(lr.rows.len()),
                        definition: DefinitionVersion(
                            NonZeroU32::new(last.definition as u32 + 1).expect("non-zero"),
                        ),
                        via: kind.typed(),
                    },
                ));
            }
        }
        found.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        found
            .into_iter()
            .map(|(_, _, dependent)| dependent)
            .collect()
    }

    /// Applies one event to the model. `None` when the event does not apply.
    pub fn resolve(&mut self, event: &Event) -> Option<Action> {
        match event {
            Event::Mint { org, table, label } => Some(self.mint(*org, *table, *label)),
            Event::Redeclare { lr, label } => {
                let slot = self.slot_of(*lr)?;
                self.redeclare(slot, *label)
            }
            Event::Define { lr, refs } => {
                let slot = self.slot_of(*lr)?;
                self.define(slot, refs)
            }
            Event::Reschema { lr } => {
                let slot = self.slot_of(*lr)?;
                self.reschema(slot)
            }
            Event::Commit {
                lr,
                definition,
                schema,
            } => {
                let slot = self.slot_of(*lr)?;
                self.version(slot, *definition, *schema, false)
            }
            Event::Retire {
                lr,
                definition,
                schema,
            } => {
                let slot = self.slot_of(*lr)?;
                self.version(slot, *definition, *schema, true)
            }
            Event::Restore {
                lr,
                definition,
                schema,
            } => {
                let slot = self.slot_of(*lr)?;
                self.restore(slot, *definition, *schema)
            }
            Event::Abandon { lr } => {
                let slot = self.slot_of(*lr)?;
                self.abandon(slot)
            }
            Event::ReleaseLabel { lr } => {
                let slot = self.slot_of(*lr)?;
                self.release(slot)
            }
        }
    }

    fn mint(&mut self, org: usize, table: bool, label: Option<usize>) -> Action {
        let slot = self.lrs.len();
        let label = label.map(|l| l % LABELS);
        let state = if table {
            TableState::Pending
        } else {
            TableState::Live
        };
        self.lrs
            .push(ModelLr::new(org, table, label.map(|l| (l, false))));
        Action::Mint {
            slot,
            org,
            table,
            label,
            state,
        }
    }

    fn can(&self, slot: usize, states: &[TableState]) -> bool {
        let lr = &self.lrs[slot];
        lr.table && states.contains(&lr.state)
    }

    fn define(&mut self, slot: usize, refs: &[(usize, RefKind)]) -> Option<Action> {
        if !self.can(
            slot,
            &[TableState::Pending, TableState::Live, TableState::Retired],
        ) {
            return None;
        }
        let len = self.lrs.len();
        let targets: Vec<(usize, RefKind)> =
            refs.iter().map(|&(to, kind)| (to % len, kind)).collect();
        let lr = &mut self.lrs[slot];
        lr.definitions.push(targets.clone());
        Some(Action::Define {
            slot,
            version: lr.definitions.len() as i64,
            refs: targets,
        })
    }

    fn reschema(&mut self, slot: usize) -> Option<Action> {
        if !self.can(
            slot,
            &[TableState::Pending, TableState::Live, TableState::Retired],
        ) {
            return None;
        }
        let lr = &mut self.lrs[slot];
        lr.schemas += 1;
        Some(Action::Reschema {
            slot,
            version: lr.schemas as i64,
        })
    }

    /// A version row chosen from existing rows. `None` when the LR has no
    /// definition, or a schema is named before any exists.
    fn version(
        &mut self,
        slot: usize,
        definition: usize,
        schema: Option<usize>,
        retired: bool,
    ) -> Option<Action> {
        let allowed: &[TableState] = if retired {
            &[TableState::Live]
        } else {
            &[TableState::Pending, TableState::Live]
        };
        if !self.can(slot, allowed) {
            return None;
        }
        self.push_row(slot, definition, schema, retired)
    }

    fn restore(&mut self, slot: usize, definition: usize, schema: Option<usize>) -> Option<Action> {
        if !self.can(slot, &[TableState::Retired]) {
            return None;
        }
        self.push_row(slot, definition, schema, false)
    }

    fn push_row(
        &mut self,
        slot: usize,
        definition: usize,
        schema: Option<usize>,
        retired: bool,
    ) -> Option<Action> {
        let lr = &self.lrs[slot];
        if lr.definitions.is_empty() {
            return None;
        }
        let definition = definition % lr.definitions.len();
        let schema = match schema {
            None => None,
            Some(_) if lr.schemas == 0 => return None,
            Some(index) => Some(index % lr.schemas),
        };
        let state = if retired {
            TableState::Retired
        } else {
            TableState::Live
        };
        let lr = &mut self.lrs[slot];
        lr.rows.push(Row {
            definition,
            schema,
            retired,
        });
        lr.state = state;
        Some(Action::Version {
            slot,
            row: lr.rows.len() as i64,
            retired,
            definition: definition as i64 + 1,
            schema: schema.map(|s| s as i64 + 1),
            state,
        })
    }

    fn abandon(&mut self, slot: usize) -> Option<Action> {
        if !self.can(slot, &[TableState::Pending]) {
            return None;
        }
        self.lrs[slot].state = TableState::Abandoned;
        Some(Action::SetState {
            slot,
            state: TableState::Abandoned,
        })
    }

    fn release(&mut self, slot: usize) -> Option<Action> {
        let lr = &mut self.lrs[slot];
        match lr.label {
            Some((label, false)) => {
                lr.label = Some((label, true));
                Some(Action::ReleaseLabel { slot })
            }
            _ => None,
        }
    }

    fn redeclare(&mut self, slot: usize, choice: usize) -> Option<Action> {
        let org = self.lrs[slot].org;
        let in_org = self.lrs.iter().filter(|lr| lr.org == org);
        let released: BTreeSet<usize> = in_org
            .clone()
            .filter_map(|lr| match lr.label {
                Some((label, true)) => Some(label),
                _ => None,
            })
            .collect();
        let held: BTreeSet<usize> = in_org
            .filter_map(|lr| match lr.label {
                Some((label, false)) => Some(label),
                _ => None,
            })
            .collect();
        let free: Vec<usize> = released.difference(&held).copied().collect();
        if free.is_empty() {
            return None;
        }
        let label = free[choice % free.len()];
        let new_slot = self.lrs.len();
        self.lrs.push(ModelLr::new(org, true, Some((label, false))));
        Some(Action::Mint {
            slot: new_slot,
            org,
            table: true,
            label: Some(label),
            state: TableState::Pending,
        })
    }
}

fn version_of(rows: usize) -> Version {
    Version(NonZeroU32::new(rows as u32).expect("row count is non-zero for a dependent"))
}

/// Replays `Action`s into SQLite. Writes only what the model accepts.
pub struct Loader {
    history: History,
    model: Model,
}

impl Loader {
    pub fn new(history: History) -> Self {
        Self {
            history,
            model: Model::default(),
        }
    }

    pub fn model(&self) -> &Model {
        &self.model
    }

    /// Applies one event. Returns `false` when the event did not apply.
    pub async fn step(&mut self, event: &Event) -> bool {
        let Some(action) = self.model.resolve(event) else {
            return false;
        };
        self.write(action).await;
        true
    }

    async fn write(&mut self, action: Action) {
        match action {
            Action::Mint {
                slot,
                org,
                table,
                label,
                state,
            } => {
                self.history.in_org(&org_name(org));
                let kind = if table { "Table" } else { "Source" };
                self.history
                    .lr(lr_uuid_number(slot), kind, state_text(state), None)
                    .await;
                if let Some(label) = label {
                    let owner = self.history.accepted().await;
                    self.history
                        .label(&owner, lr_uuid_number(slot), &label_name(label), false)
                        .await;
                }
            }
            Action::Define {
                slot,
                version,
                refs,
            } => {
                self.in_org_of(slot);
                let accepted = self.history.accepted().await;
                self.history
                    .definition(lr_uuid_number(slot), version, &accepted.change)
                    .await;
                for (ord, (target, kind)) in refs.iter().enumerate() {
                    self.history
                        .reference(
                            lr_uuid_number(slot),
                            version,
                            ord as i64,
                            kind.text(),
                            lr_uuid_number(*target),
                        )
                        .await;
                }
            }
            Action::Reschema { slot, version } => {
                self.in_org_of(slot);
                let accepted = self.history.accepted().await;
                self.history
                    .schema(lr_uuid_number(slot), version, &accepted.change)
                    .await;
            }
            Action::Version {
                slot,
                row,
                retired,
                definition,
                schema,
                state,
            } => {
                self.in_org_of(slot);
                let accepted = self.history.accepted().await;
                let binding = if retired { "Retired" } else { "Generation" };
                self.history
                    .version(
                        lr_uuid_number(slot),
                        row,
                        &accepted,
                        binding,
                        definition,
                        schema,
                    )
                    .await;
                self.set_state(slot, state).await;
            }
            Action::SetState { slot, state } => self.set_state(slot, state).await,
            Action::ReleaseLabel { slot } => {
                self.history.release_label(lr_uuid_number(slot), T0).await;
            }
        }
    }

    fn in_org_of(&mut self, slot: usize) {
        let org = self.model.org_of(slot);
        self.history.in_org(&org_name(org));
    }

    async fn set_state(&mut self, slot: usize, state: TableState) {
        self.history
            .set_state(lr_uuid_number(slot), state_text(state))
            .await;
    }
}

fn lr_uuid_number(slot: usize) -> u128 {
    slot as u128 + 1
}

/// Strategy for one history: 2–4 orgs, 1–6 Mints per org, then the coverage
/// tail for every Table Mint, then up to 60 random events.
pub fn case() -> impl Strategy<Value = Vec<Event>> {
    (2..=MAX_ORGS)
        .prop_flat_map(|orgs| {
            let per_org: Vec<_> = (0..orgs)
                .map(|_| prop::collection::vec(lr_spec(), 1..=MAX_LRS_PER_ORG))
                .collect();
            (
                per_org,
                prop::collection::vec(random_event(), 0..=MAX_RANDOM_EVENTS),
            )
        })
        .prop_map(|(per_org, random)| assemble(per_org, random))
}

#[derive(Debug, Clone)]
struct LrSpec {
    table: bool,
    labelled: bool,
}

fn lr_spec() -> impl Strategy<Value = LrSpec> {
    (any::<bool>(), any::<bool>()).prop_map(|(table, labelled)| LrSpec { table, labelled })
}

fn assemble(per_org: Vec<Vec<LrSpec>>, random: Vec<Event>) -> Vec<Event> {
    let mut mints = vec![];
    let mut tails = vec![];
    for (org, specs) in per_org.iter().enumerate() {
        for (position, spec) in specs.iter().enumerate() {
            let slot = mints.len();
            mints.push(Event::Mint {
                org,
                table: spec.table,
                label: spec.labelled.then_some(position),
            });
            if spec.table {
                tails.extend(coverage_tail(slot));
            }
        }
    }
    mints.into_iter().chain(tails).chain(random).collect()
}

/// Guarantees P3's schema-only and definition-only pairs for a Table: rows
/// (def 0, schema 0), (def 0, schema 1), (def 1, schema 1).
fn coverage_tail(lr: usize) -> Vec<Event> {
    vec![
        Event::Define { lr, refs: vec![] },
        Event::Define { lr, refs: vec![] },
        Event::Reschema { lr },
        Event::Reschema { lr },
        Event::Commit {
            lr,
            definition: 0,
            schema: Some(0),
        },
        Event::Commit {
            lr,
            definition: 0,
            schema: Some(1),
        },
        Event::Commit {
            lr,
            definition: 1,
            schema: Some(1),
        },
    ]
}

fn ref_kind() -> impl Strategy<Value = RefKind> {
    prop_oneof![
        Just(RefKind::StoredRef),
        Just(RefKind::Edge),
        Just(RefKind::TemporalSelection),
    ]
}

fn index() -> impl Strategy<Value = usize> {
    any::<usize>()
}

fn random_event() -> impl Strategy<Value = Event> {
    prop_oneof![
        (index(), prop::collection::vec((index(), ref_kind()), 0..=3))
            .prop_map(|(lr, refs)| Event::Define { lr, refs }),
        index().prop_map(|lr| Event::Reschema { lr }),
        (index(), index(), prop::option::of(index())).prop_map(|(lr, definition, schema)| {
            Event::Commit {
                lr,
                definition,
                schema,
            }
        }),
        (index(), index(), prop::option::of(index())).prop_map(|(lr, definition, schema)| {
            Event::Retire {
                lr,
                definition,
                schema,
            }
        }),
        (index(), index(), prop::option::of(index())).prop_map(|(lr, definition, schema)| {
            Event::Restore {
                lr,
                definition,
                schema,
            }
        }),
        index().prop_map(|lr| Event::Abandon { lr }),
        index().prop_map(|lr| Event::ReleaseLabel { lr }),
        (index(), index()).prop_map(|(lr, label)| Event::Redeclare { lr, label }),
    ]
}

/// Number of orgs a history uses (highest `Mint` org index + 1).
pub fn org_count(events: &[Event]) -> usize {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Mint { org, .. } => Some(org + 1),
            _ => None,
        })
        .max()
        .unwrap_or(0)
}

/// Number of `Mint` events. Their LRs are slots `0..initial_mints(events)`.
pub fn initial_mints(events: &[Event]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, Event::Mint { .. }))
        .count()
}

/// Deletes the SQLite file and its WAL/SHM siblings on drop.
pub struct TempDb(PathBuf);

impl TempDb {
    fn new(tag: &str) -> Self {
        let seq = DB_SEQ.fetch_add(1, Ordering::Relaxed);
        Self(std::env::temp_dir().join(format!(
            "stair_table_props_{tag}_{}_{seq}.db",
            std::process::id()
        )))
    }

    pub fn url(&self) -> String {
        format!("sqlite://{}", self.0.display())
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

/// A fresh SQLite store and a raw fixture connection on one temp file.
pub async fn open(tag: &str) -> (SqlJobSpecStore, History, TempDb) {
    let db = TempDb::new(tag);
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&db.url()).expect("valid catalog url"),
    };
    let options = StoreOptions {
        lock_probe_interval: Duration::from_millis(100),
        ..StoreOptions::default()
    };
    let store = SqlJobSpecStore::connect_with(backend, options)
        .await
        .expect("connect sqlite store");
    let mut conn = SqliteConnection::connect(&db.url())
        .await
        .expect("raw sqlite");
    // Fixture writes only: skip the per-commit fsync (throwaway temp file).
    query("PRAGMA synchronous = OFF")
        .execute(&mut conn)
        .await
        .expect("pragma synchronous");
    (store, History::new(conn), db)
}
