// SPDX-License-Identifier: Apache-2.0
//! Stored-row reads of the Stair Table: the row types, the statements that
//! fetch typed tuples, and the decoders that refuse a bad row. The table reads
//! and the lakehouse state import this file, never the authority workflow.

use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use sqlx::FromRow;
use uuid::Uuid;

use crate::db::tx::StoreError;
use crate::db::{Arg, Tx};
use crate::ids::{
    AttemptId, DeclarationKey, DefinitionVersion, Digest, LabelSlot, LrKind, SchemaVersion, TableId,
};
use crate::schema::{ColumnId, DeclaredSchema, FrozenSchema, SchemaReadError, SchemaRow};

/// Stored value <-> closed enum: `as_str` is the variant name.
macro_rules! text_enum {
    ($ty:ident [$($variant:ident),+]) => {
        impl $ty {
            pub(crate) fn as_str(self) -> &'static str {
                match self { $(Self::$variant => stringify!($variant)),+ }
            }

            pub(crate) fn parse(text: &str) -> Result<Self, StoreError> {
                [$(Self::$variant),+]
                    .into_iter()
                    .find(|v| v.as_str() == text)
                    .ok_or(StoreError::Defect(concat!("unknown ", stringify!($ty))))
            }
        }
    };
}

text_enum!(LrKind [Table, Source, Export, ServingRoute, Job, StreamGroup]);
text_enum!(TypedRefKind [StoredRef, Edge, TemporalSelection]);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishedBinding {
    Generation,
    Execution,
    Retired,
}
text_enum!(PublishedBinding [Generation, Execution, Retired]);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelRow {
    pub slot: LabelSlot,
    pub state: LabelState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelState {
    Live {
        table_id: TableId,
        kind: LrKind,
        key: DeclarationKey,
    },
    Reserved {
        attempt: AttemptId,
        key: DeclarationKey,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionRow {
    pub table_id: TableId,
    pub version: DefinitionVersion,
    pub body: Vec<u8>,
    pub body_digest: Digest,
    pub refs: Vec<TypedRef>,
    pub declaration: Option<DeclaredSchema>,
}

/// AUTH-3.2: a reference stored with its definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypedRef {
    pub kind: TypedRefKind,
    pub target: RefTarget,
    pub detail: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedRefKind {
    StoredRef,
    Edge,
    TemporalSelection,
}

/// Never a declared target (NAMES-I3.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefTarget {
    Existing(TableId),
    OrgLedger,
}

/// `namespace, label, owner_attempt, declaration_key, table_id, kind`.
pub(crate) type LabelRaw = (
    String,
    String,
    String,
    Vec<u8>,
    Option<String>,
    Option<String>,
);

/// `kind, target_lr, detail`.
pub(crate) type RefRow = (String, Option<String>, Vec<u8>);
/// `format, bytes, digest`.
pub(crate) type DeclaredRow = (i16, Vec<u8>, Vec<u8>);
/// `format, frozen_schema, payload_digest, max_column_id, base_schema_version`.
pub(crate) type SchemaRevisionRow = (i16, Vec<u8>, Vec<u8>, i64, Option<i64>);

pub(crate) fn uuid(text: &str) -> Result<Uuid, StoreError> {
    Uuid::parse_str(text).map_err(|_| StoreError::Defect("uuid"))
}

pub(crate) fn table_id(text: &str) -> Result<TableId, StoreError> {
    uuid(text).map(TableId)
}

pub(crate) fn non_zero(value: i64) -> Result<NonZeroU32, StoreError> {
    u32::try_from(value)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or(StoreError::Defect("version"))
}

pub(crate) fn digest(bytes: Vec<u8>) -> Result<Digest, StoreError> {
    <[u8; 32]>::try_from(bytes)
        .map(Digest)
        .map_err(|_| StoreError::Defect("digest"))
}

/// `what` names the stored value in the `Decode` label.
pub(crate) fn time(text: &str, what: &'static str) -> Result<DateTime<Utc>, StoreError> {
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| StoreError::Defect(what))
}

/// AUTH-18.5: the side row's refusals are the payload's, never defaulted.
pub(crate) fn declared(row: DeclaredRow) -> Result<DeclaredSchema, SchemaReadError> {
    let (format, bytes, stored) = row;
    let format = u16::try_from(format).unwrap_or(u16::MAX);
    let stored = <[u8; 32]>::try_from(stored).map_err(|_| SchemaReadError::DigestMismatch)?;
    DeclaredSchema::decode(format, &bytes, &Digest(stored))
}

pub(crate) fn definition_from(
    lr: &str,
    version: i64,
    (body, stored): (Vec<u8>, Vec<u8>),
    refs: Vec<RefRow>,
    declaration: Option<DeclaredRow>,
) -> Result<DefinitionRow, StoreError> {
    let body_digest = digest(stored)?;
    if Digest::of(&body) != body_digest {
        return Err(StoreError::Defect("definition digest"));
    }
    let refs = refs
        .into_iter()
        .map(|(kind, target, detail)| {
            Ok(TypedRef {
                kind: TypedRefKind::parse(&kind)?,
                target: target.map_or(Ok(RefTarget::OrgLedger), |lr| {
                    table_id(&lr).map(RefTarget::Existing)
                })?,
                detail,
            })
        })
        .collect::<Result<_, StoreError>>()?;
    Ok(DefinitionRow {
        table_id: table_id(lr)?,
        version: DefinitionVersion(non_zero(version)?),
        body,
        body_digest,
        refs,
        declaration: declaration
            .map(declared)
            .transpose()
            .map_err(|_| StoreError::Defect("declared schema"))?,
    })
}

/// AUTH-18.3: the outer error is the store's, the inner one the payload's.
pub(crate) fn schema_from(
    lr: &str,
    version: i64,
    row: Option<SchemaRevisionRow>,
) -> Result<Result<FrozenSchema, SchemaReadError>, StoreError> {
    let Some((format, bytes, stored, max_column_id, base)) = row else {
        return Ok(Err(SchemaReadError::Missing));
    };
    let (Ok(format), Ok(max_column_id)) = (u16::try_from(format), u32::try_from(max_column_id))
    else {
        return Ok(Err(SchemaReadError::RowMismatch));
    };
    let base = base.map(non_zero).transpose();
    let (Ok(base), Ok(schema_version)) = (base, non_zero(version)) else {
        return Ok(Err(SchemaReadError::RowMismatch));
    };
    let row = SchemaRow {
        format,
        table_id: table_id(lr)?,
        schema_version: SchemaVersion(schema_version),
        base_schema_version: base.map(SchemaVersion),
        max_column_id: ColumnId(max_column_id),
    };
    Ok(FrozenSchema::decode(&bytes, &digest(stored)?, &row))
}

pub(crate) fn labels(raw: Vec<LabelRaw>) -> Result<Vec<LabelRow>, StoreError> {
    raw.into_iter()
        .map(|(namespace, label, owner, key, lr, kind)| {
            let state = match (lr, kind) {
                (Some(lr), Some(kind)) => LabelState::Live {
                    table_id: table_id(&lr)?,
                    kind: LrKind::parse(&kind)?,
                    key: DeclarationKey(key),
                },
                (None, _) => LabelState::Reserved {
                    attempt: AttemptId(uuid(&owner)?),
                    key: DeclarationKey(key),
                },
                (Some(_), None) => return Err(StoreError::Defect("label without an LR")),
            };
            Ok(LabelRow {
                slot: LabelSlot { namespace, label },
                state,
            })
        })
        .collect()
}

pub(crate) const DEFINITION: &str = "SELECT body, body_digest FROM definition_version \
     WHERE table_id = $1 AND definition_version = $2";
pub(crate) const REFS: &str = "SELECT kind, target_lr, detail FROM definition_ref \
     WHERE table_id = $1 AND definition_version = $2 ORDER BY ord";
pub(crate) const DECLARED: &str = "SELECT format, bytes, digest FROM declared_schema \
     WHERE table_id = $1 AND definition_version = $2";
pub(crate) const SCHEMA: &str = "SELECT format, frozen_schema, payload_digest, max_column_id, \
     base_schema_version FROM schema_revision WHERE table_id = $1 AND schema_version = $2";
pub(crate) const LABELS: &str = "SELECT b.namespace, b.label, b.owner_attempt, b.declaration_key, \
     b.table_id, l.kind FROM table_label b LEFT JOIN stair_table l ON l.table_id = b.table_id \
     WHERE b.org = $1 AND b.released_at IS NULL ORDER BY b.namespace, b.label";

#[derive(FromRow)]
struct DefinitionStored {
    body: Vec<u8>,
    body_digest: Vec<u8>,
}

#[derive(FromRow)]
struct RefStored {
    kind: String,
    target_lr: Option<String>,
    detail: Vec<u8>,
}

impl RefStored {
    fn raw(self) -> RefRow {
        (self.kind, self.target_lr, self.detail)
    }
}

#[derive(FromRow)]
struct DeclaredStored {
    format: i16,
    bytes: Vec<u8>,
    digest: Vec<u8>,
}

impl DeclaredStored {
    fn raw(self) -> DeclaredRow {
        (self.format, self.bytes, self.digest)
    }
}

#[derive(FromRow)]
struct SchemaStored {
    format: i16,
    frozen_schema: Vec<u8>,
    payload_digest: Vec<u8>,
    max_column_id: i64,
    base_schema_version: Option<i64>,
}

impl SchemaStored {
    fn raw(self) -> SchemaRevisionRow {
        (
            self.format,
            self.frozen_schema,
            self.payload_digest,
            self.max_column_id,
            self.base_schema_version,
        )
    }
}

pub(crate) async fn definition(
    tx: &mut Tx<'_>,
    lr: &str,
    version: i64,
) -> Result<Option<DefinitionRow>, StoreError> {
    let args = [Arg::Text(lr), Arg::Int(version)];
    let Some(body) = tx.one::<DefinitionStored>(DEFINITION, &args).await? else {
        return Ok(None);
    };
    let refs = tx.all::<RefStored>(REFS, &args).await?;
    let declared = tx.one::<DeclaredStored>(DECLARED, &args).await?;
    definition_from(
        lr,
        version,
        (body.body, body.body_digest),
        refs.into_iter().map(RefStored::raw).collect(),
        declared.map(DeclaredStored::raw),
    )
    .map(Some)
}

pub(crate) async fn schema(
    tx: &mut Tx<'_>,
    lr: &str,
    version: i64,
) -> Result<Result<FrozenSchema, SchemaReadError>, StoreError> {
    let revision = tx
        .one::<SchemaStored>(SCHEMA, &[Arg::Text(lr), Arg::Int(version)])
        .await?;
    schema_from(lr, version, revision.map(SchemaStored::raw))
}
