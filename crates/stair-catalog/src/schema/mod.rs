// SPDX-License-Identifier: Apache-2.0
//! `FrozenSchema` V1 (SCH-S1) and `DeclaredSchema` (SCH-S9.1): pure values,
//! the format-1 canonical codec (AUTH-18.2) and the invariant checks. No
//! database access. There is no `ObservedSchema` here and no conversion into
//! `FrozenSchema`: the only way in is `decode`, which checks everything.
//!
//! ```compile_fail,E0277
//! use stair_catalog::FrozenSchema;
//!
//! struct ObservedSchema;
//! let _: FrozenSchema = ObservedSchema.into();
//! ```

mod check;
mod codec;
mod error;

#[cfg(test)]
use std::num::NonZeroU32;

#[cfg(test)]
use uuid::Uuid;

use crate::ids::{DefinitionVersion, Digest, SchemaVersion, TableId};

pub use error::{SchemaDefect, SchemaReadError};

/// Encoding of every payload this module reads and writes (AUTH-18.1).
pub const FORMAT_V1: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ColumnId(pub u32);

/// N3-normalized by the caller (NAMES); compared as given.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ColumnLabel(pub String);

/// The closed token inventory of P7.17 §4. No modifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrozenType {
    Integer,
    Bigint,
    DoublePrecision,
    Text,
    Varchar,
    Boolean,
    Date,
    Timestamp,
    Timestamptz,
    Interval,
    Bytea,
    Jsonb,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParsePresence {
    Optional,
    Required,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColdProjection {
    Mapped,
    ExcludedNoIcebergType,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenColumn {
    pub id: ColumnId,
    pub name: ColumnLabel,
    pub ty: FrozenType,
    pub nullable: bool,
    pub parse_presence: Option<ParsePresence>,
    /// `Some(1..=n)` iff live.
    pub position: Option<u16>,
    pub added_in: SchemaVersion,
    pub dropped_in: Option<SchemaVersion>,
    pub retyped_from: Option<ColumnId>,
    /// W38 widenings of this id: `(version, from, to)`.
    pub type_history: Vec<(SchemaVersion, FrozenType, FrozenType)>,
    pub cold: ColdProjection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowClass {
    Append,
    Keyed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TablePlacement {
    HotOnly,
    Mirrored,
    ServingAddress,
    ExportTopic,
}

/// Partition spec bytes: SCHEMA's encoding, never read here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec(pub Vec<u8>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableMeta {
    pub class: RowClass,
    pub placement: TablePlacement,
    pub key: Vec<ColumnId>,
    pub upsert: Vec<ColumnId>,
    pub record_id_inputs: Vec<ColumnId>,
    pub time_column: Option<ColumnId>,
    pub partition: Option<PartitionSpec>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DerivationRoute {
    Fixed,
    ParseDeclared,
    BatchPlan,
    RwPlanProbe,
    Declared,
    ExportProjection,
    ServingProjection,
}

/// RW or DataFusion version string that planned the revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineVersion(pub String);

/// Registry row admitting the route (SCH-S4.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvidenceRef(pub String);

/// SCH-D9 admits only the declared source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialSchema {
    Declared {
        definition_version: DefinitionVersion,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TemporalSchemaRef {
    Previous { schema_version: SchemaVersion },
    InitialEmpty { initial: InitialSchema },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivationOrigin {
    pub route: DerivationRoute,
    pub engine: Option<EngineVersion>,
    pub evidence: Option<EvidenceRef>,
    /// Pinned upstream revisions read (SCH-S4.1).
    pub inputs: Vec<(TableId, SchemaVersion)>,
    pub temporal: Option<TemporalSchemaRef>,
}

/// One immutable revision. Format V1 is the only one this type can hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenSchema {
    pub table_id: TableId,
    pub schema_version: SchemaVersion,
    pub base_schema_version: Option<SchemaVersion>,
    pub max_column_id: ColumnId,
    pub columns: Vec<FrozenColumn>,
    pub table: TableMeta,
    pub origin: DerivationOrigin,
}

/// The typed `schema_revision` columns a payload must equal (AUTH-18.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchemaRow {
    pub format: u16,
    pub table_id: TableId,
    pub schema_version: SchemaVersion,
    pub base_schema_version: Option<SchemaVersion>,
    pub max_column_id: ColumnId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDecl {
    pub name: ColumnLabel,
    pub ty: FrozenType,
    pub nullable: bool,
}

/// Untrusted author input once validated; never converts to `FrozenSchema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredSchema {
    pub columns: Vec<ColumnDecl>,
}

#[cfg(test)]
pub(crate) fn sample() -> FrozenSchema {
    let version = |n| SchemaVersion(NonZeroU32::new(n).unwrap());
    let column = |id, name: &str, position, dropped_in| FrozenColumn {
        id: ColumnId(id),
        name: ColumnLabel(name.to_owned()),
        ty: FrozenType::Bigint,
        nullable: true,
        parse_presence: None,
        position,
        added_in: version(1),
        dropped_in,
        retyped_from: None,
        type_history: vec![],
        cold: ColdProjection::Mapped,
    };
    FrozenSchema {
        table_id: TableId(Uuid::from_u128(7)),
        schema_version: version(2),
        base_schema_version: Some(version(1)),
        max_column_id: ColumnId(3),
        columns: vec![
            column(1, "id", Some(1), None),
            column(2, "old", None, Some(version(2))),
            column(3, "name", Some(2), None),
        ],
        table: TableMeta {
            class: RowClass::Keyed,
            placement: TablePlacement::Mirrored,
            key: vec![ColumnId(1)],
            upsert: vec![ColumnId(3)],
            record_id_inputs: vec![],
            time_column: None,
            partition: Some(PartitionSpec(vec![1, 2])),
        },
        origin: DerivationOrigin {
            route: DerivationRoute::BatchPlan,
            engine: Some(EngineVersion("df-54".to_owned())),
            evidence: None,
            inputs: vec![(TableId(Uuid::from_u128(9)), version(4))],
            temporal: Some(TemporalSchemaRef::Previous {
                schema_version: version(1),
            }),
        },
    }
}
