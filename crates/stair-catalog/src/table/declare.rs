// SPDX-License-Identifier: Apache-2.0
//! The minimal fenced Stair Table writer (spec D-CT58, program § 2.11). Three
//! keyed transitions declare one Table: `reserve` (T0), `define` (T1) and
//! `publish` (Tc). Each is one [`Db::run`], so it commits once or not at all and
//! writes nothing after the owner fence moved. The only workflow rows are the
//! direct-declare `attempt` and `change_record` that migration 0013 forces.

use std::num::NonZeroU32;

use async_trait::async_trait;
use chrono::SecondsFormat;
use uuid::Uuid;

use crate::OrgId;
use crate::SqlJobSpecStore;
use crate::db::keyed::{Claim, claim};
use crate::db::tx::StoreError;
use crate::db::{Arg, Db, Mode, Transition, Tx};
use crate::ids::{DefinitionVersion, Digest, LabelSlot, LrKind, TableId, Version};
use crate::schema::{FORMAT_V1, FrozenSchema};
use crate::table::declare_sql::sql;
use crate::table::records::{RefTarget, TypedRef, table_id};

const SUBMITTED_BY: &str = "direct-declare";
const FIRST: NonZeroU32 = NonZeroU32::MIN;

/// What a keyed step found under its key (the `keyed.rs` claim, surfaced).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step<T> {
    /// The step wrote its rows.
    Written(T),
    /// The key already held this exact work; nothing was written.
    Same(T),
    /// The key holds different work.
    Conflict,
    /// T0 only: the label is held by this `Retired` table, even on a matching key.
    Retired(TableId),
}

/// T0 input. `key` is the digest of the lowered entry.
#[derive(Debug, Clone)]
pub struct ReserveTable {
    pub org: OrgId,
    pub slot: LabelSlot,
    pub kind: LrKind,
    pub key: Digest,
}

/// T1 input: definition version 1 and schema version 1 only.
#[derive(Debug, Clone)]
pub struct Define {
    pub org: OrgId,
    pub lr: TableId,
    pub body: Vec<u8>,
    pub refs: Vec<TypedRef>,
    /// An encoded `DeclaredSchema`.
    pub declared: Vec<u8>,
    pub schema: FrozenSchema,
}

/// Tc input: version 1, binding `Generation`.
#[derive(Debug, Clone)]
pub struct Publish {
    pub org: OrgId,
    pub lr: TableId,
}

/// T2 input (D-RW28): the next definition and schema version of a `Live` table.
/// `base` is the table version the caller read; `schema` is the full next revision.
#[derive(Debug, Clone)]
pub struct Alter {
    pub org: OrgId,
    pub lr: TableId,
    pub base: Version,
    /// An encoded `DeclaredSchema`.
    pub declared: Vec<u8>,
    pub schema: FrozenSchema,
}

/// Retire input: `Live` to `Retired` (D-CT60, PA-GV7).
#[derive(Debug, Clone)]
pub struct Retire {
    pub org: OrgId,
    pub lr: TableId,
}

/// Abandon input: `Pending` to `Abandoned`, labels released (PA-GV9).
#[derive(Debug, Clone)]
pub struct Abandon {
    pub org: OrgId,
    pub lr: TableId,
}

/// One label slot. `Released` empty means no row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelHold {
    /// The unreleased row.
    Unreleased(TableId),
    /// Every released holder of the slot. Empty means the slot is absent.
    Released(Vec<TableId>),
}

/// The store's own fenced `Db`: same pool, epoch and lost signal.
#[derive(Clone)]
pub struct TableWriter {
    db: Db,
}

impl TableWriter {
    #[must_use]
    pub fn of(store: &SqlJobSpecStore) -> Self {
        Self {
            db: store.db().clone(),
        }
    }

    /// T0: the label's `table_id`, minted `Pending` on a fresh label.
    pub async fn reserve(&self, req: ReserveTable) -> Result<Step<TableId>, StoreError> {
        self.db.run(req).await
    }

    /// T1: definition and schema version 1.
    pub async fn define(&self, req: Define) -> Result<Step<DefinitionVersion>, StoreError> {
        self.db.run(req).await
    }

    /// Tc: version 1 and the LR `Live`.
    pub async fn publish(&self, req: Publish) -> Result<Step<Version>, StoreError> {
        self.db.run(req).await
    }

    /// T2: definition and schema version `n + 1` of a `Live` table, published as
    /// one new table version. `Same` when the latest version already holds `schema`.
    pub async fn alter(&self, req: Alter) -> Result<Step<Version>, StoreError> {
        self.db.run(req).await
    }

    /// `Live` to `Retired` in one fenced write. `Same` on the full replay witness.
    pub async fn retire(&self, req: Retire) -> Result<Step<Version>, StoreError> {
        self.db.run(req).await
    }

    /// `Pending` to `Abandoned`, labels released. `Same` when already abandoned.
    pub async fn abandon(&self, req: Abandon) -> Result<Step<()>, StoreError> {
        self.db.run(req).await
    }

    /// The slot's unreleased holder, or its released holders.
    pub async fn label_hold(&self, org: &OrgId, slot: &LabelSlot) -> Result<LabelHold, StoreError> {
        self.db
            .run(ReadLabelHold {
                org: org.clone(),
                slot: slot.clone(),
            })
            .await
    }

    /// Sets `released_at` on every unreleased label of a `Retired` table.
    /// `Same` when none remain. `Conflict` when the table is not `Retired`.
    pub async fn release_labels(&self, org: OrgId, lr: TableId) -> Result<Step<()>, StoreError> {
        self.db.run(ReleaseLabels { org, lr }).await
    }
}

struct ReadLabelHold {
    org: OrgId,
    slot: LabelSlot,
}

struct ReleaseLabels {
    org: OrgId,
    lr: TableId,
}

#[async_trait]
impl Transition for ReadLabelHold {
    type Out = LabelHold;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let rows = tx
            .all::<(String, bool)>(
                sql::LABEL_HOLD,
                &[
                    Arg::Text(self.org.as_str()),
                    Arg::Text(&self.slot.namespace),
                    Arg::Text(&self.slot.label),
                ],
            )
            .await?;
        let mut released = Vec::new();
        for (id, unreleased) in rows {
            let id = table_id(&id)?;
            if unreleased {
                return Ok(LabelHold::Unreleased(id));
            }
            released.push(id);
        }
        Ok(LabelHold::Released(released))
    }
}

#[async_trait]
impl Transition for ReleaseLabels {
    type Out = Step<()>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let id = self.lr.0.to_string();
        let Some((state, ..)) = tx
            .one::<(String, String, Option<String>)>(
                sql::TABLE_OF,
                &[Arg::Text(&id), Arg::Text(self.org.as_str())],
            )
            .await?
        else {
            return Ok(Step::Conflict);
        };
        if state != "Retired" {
            return Ok(Step::Conflict);
        }
        let at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
        let released = tx
            .exec(sql::RELEASE_LABEL, &[Arg::Text(&id), Arg::Text(&at)])
            .await?;
        if released == 0 {
            Ok(Step::Same(()))
        } else {
            Ok(Step::Written(()))
        }
    }
}

fn stored_digest(bytes: Vec<u8>) -> Result<Digest, StoreError> {
    <[u8; 32]>::try_from(bytes)
        .map(Digest)
        .map_err(|_| StoreError::Defect("digest"))
}

#[async_trait]
impl Transition for ReserveTable {
    type Out = Step<TableId>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let org = self.org.as_str();
        let slot = [
            Arg::Text(org),
            Arg::Text(&self.slot.namespace),
            Arg::Text(&self.slot.label),
        ];
        let mut pending = None;
        let stored = match tx
            .one::<(Option<String>, Vec<u8>, Option<String>)>(sql::LABEL_OWNER, &slot)
            .await?
        {
            None => None,
            Some((Some(lr), key, state)) => {
                let lr = table_id(&lr)?;
                match state.as_deref() {
                    Some("Retired") => return Ok(Step::Retired(lr)),
                    Some("Pending") => pending = Some(lr),
                    _ => {}
                }
                Some((stored_digest(key)?, lr))
            }
            Some((None, ..)) => return Ok(Step::Conflict),
        };
        match (claim(stored, &self.key), pending) {
            (Claim::Same(lr), _) => return Ok(Step::Same(lr)),
            (Claim::Conflict, Some(old)) => abandon_pending(tx, old).await?,
            (Claim::Conflict, None) => return Ok(Step::Conflict),
            (Claim::Fresh, _) => {}
        }
        let attempt = insert_attempt(tx, org, &self.key.0).await?;
        let lr = Uuid::new_v4();
        let lr_text = lr.to_string();
        tx.exec(
            sql::INSERT_LR,
            &[
                Arg::Text(&lr_text),
                Arg::Text(org),
                Arg::Text(self.kind.as_str()),
                Arg::Text(&attempt),
                Arg::Bytes(&self.key.0),
            ],
        )
        .await?;
        tx.exec(
            sql::INSERT_LABEL,
            &[
                slot[0],
                slot[1],
                slot[2],
                Arg::Text(&attempt),
                Arg::Bytes(&self.key.0),
                Arg::Text(&lr_text),
            ],
        )
        .await?;
        Ok(Step::Written(TableId(lr)))
    }
}

/// The direct-declare `attempt` row the change foreign keys force (U-RW19).
async fn insert_attempt(tx: &mut Tx<'_>, org: &str, key: &[u8]) -> Result<String, StoreError> {
    let attempt = Uuid::new_v4().to_string();
    let proposal = Uuid::new_v4().to_string();
    let at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
    tx.exec(
        sql::INSERT_DIRECT_ATTEMPT,
        &[
            Arg::Text(&attempt),
            Arg::Text(org),
            Arg::Text(&proposal),
            Arg::Bytes(key),
            Arg::Bytes(key),
            Arg::Bytes(&[]),
            Arg::Text("Accepted"),
            Arg::Bytes(&[]),
            Arg::Bytes(&[]),
            Arg::Text(&at),
            Arg::Text(SUBMITTED_BY),
        ],
    )
    .await?;
    Ok(attempt)
}

/// PA-GV9: the `Pending` table loses its label and leaves the pipeline.
async fn abandon_pending(tx: &mut Tx<'_>, lr: TableId) -> Result<(), StoreError> {
    let id = lr.0.to_string();
    let at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
    tx.exec(sql::RELEASE_LABEL, &[Arg::Text(&id), Arg::Text(&at)])
        .await?;
    tx.exec(sql::ABANDON_LR, &[Arg::Text(&id)]).await?;
    Ok(())
}

#[async_trait]
impl Transition for Abandon {
    type Out = Step<()>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let id = self.lr.0.to_string();
        let Some((state, ..)) = tx
            .one::<(String, String, Option<String>)>(
                sql::TABLE_OF,
                &[Arg::Text(&id), Arg::Text(self.org.as_str())],
            )
            .await?
        else {
            return Ok(Step::Conflict);
        };
        match state.as_str() {
            "Abandoned" => Ok(Step::Same(())),
            "Pending" => abandon_pending(tx, self.lr)
                .await
                .map(|()| Step::Written(())),
            _ => Ok(Step::Conflict),
        }
    }
}

#[async_trait]
impl Transition for Retire {
    type Out = Step<Version>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let org = self.org.as_str();
        let id = self.lr.0.to_string();
        let Some((state, kind, retired_by)) = tx
            .one::<(String, String, Option<String>)>(
                sql::TABLE_OF,
                &[Arg::Text(&id), Arg::Text(org)],
            )
            .await?
        else {
            return Ok(Step::Conflict);
        };
        if !matches!(state.as_str(), "Live" | "Retired") {
            return Ok(Step::Conflict);
        }
        let (version, binding, definition, schema, committed) = tx
            .one::<(i64, String, i64, Option<i64>, String)>(sql::LATEST_VERSION, &[Arg::Text(&id)])
            .await?
            .ok_or(StoreError::Defect("retire without a version"))?;
        let version_of = |n: i64| {
            u32::try_from(n)
                .ok()
                .and_then(NonZeroU32::new)
                .map(Version)
                .ok_or(StoreError::Defect("retire version"))
        };
        match state.as_str() {
            "Retired" => {
                let witnessed = match &retired_by {
                    Some(change) if binding == "Retired" => tx
                        .one::<(i32,)>(
                            sql::RETIRE_WITNESS,
                            &[Arg::Text(change), Arg::Text(org), Arg::Text(&id)],
                        )
                        .await?
                        .is_some(),
                    _ => false,
                };
                if witnessed {
                    Ok(Step::Same(version_of(version)?))
                } else {
                    Ok(Step::Conflict)
                }
            }
            "Live" => {
                let next = version_of(version + 1)?;
                let attempt = insert_attempt(tx, org, self.lr.0.as_bytes()).await?;
                let change = Uuid::new_v4().to_string();
                let at = committed_after(tx.now(), &committed)?;
                let (epoch,) = tx
                    .one::<(i64,)>(sql::EPOCH, &[])
                    .await?
                    .ok_or(StoreError::Defect("fence row missing"))?;
                tx.exec(
                    sql::INSERT_CHANGE,
                    &[
                        Arg::Text(&change),
                        Arg::Text(org),
                        Arg::Text(&attempt),
                        Arg::Bytes(self.lr.0.as_bytes()),
                        Arg::Bytes(&Digest::of(self.lr.0.as_bytes()).0),
                        Arg::Text(&at),
                        Arg::Bytes(&[]),
                    ],
                )
                .await?;
                tx.exec(
                    sql::INSERT_RETIRE_MEMBER,
                    &[
                        Arg::Text(&change),
                        Arg::Text(&id),
                        Arg::Text(&kind),
                        Arg::Int(definition),
                        schema.into(),
                        Arg::Int(version),
                    ],
                )
                .await?;
                let attempt_ref = format!("{attempt}@{epoch}");
                tx.exec(
                    sql::INSERT_VERSION,
                    &[
                        Arg::Text(&id),
                        Arg::Int(version + 1),
                        Arg::Text(&change),
                        Arg::Text("Retire"),
                        Arg::Text("Retired"),
                        Arg::Int(definition),
                        schema.into(),
                        Arg::Int(version),
                        Arg::Text("Retire/DirectDeclare"),
                        Arg::Bytes(&[]),
                        Arg::Text(SUBMITTED_BY),
                        Arg::Text(&attempt_ref),
                        Arg::Text(&at),
                    ],
                )
                .await?;
                let retired = tx
                    .exec(sql::RETIRE_LR, &[Arg::Text(&id), Arg::Text(&change)])
                    .await?;
                if retired != 1 {
                    return Err(StoreError::Defect("retire lr state"));
                }
                Ok(Step::Written(next))
            }
            _ => Ok(Step::Conflict),
        }
    }
}

/// A `committed_at` past the table's latest version, so text order is time order.
fn committed_after(now: chrono::DateTime<chrono::Utc>, latest: &str) -> Result<String, StoreError> {
    let latest = chrono::DateTime::parse_from_rfc3339(latest)
        .map_err(|_| StoreError::Defect("retire committed_at"))?
        .with_timezone(&chrono::Utc);
    Ok(now
        .max(latest + chrono::Duration::microseconds(1))
        .to_rfc3339_opts(SecondsFormat::Micros, true))
}

#[async_trait]
impl Transition for Define {
    type Out = Step<DefinitionVersion>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        if self.schema.table_id != self.lr || self.schema.schema_version.0 != FIRST {
            return Err(StoreError::Defect("define schema"));
        }
        let lr = self.lr.0.to_string();
        let digest = Digest::of(&self.body);
        let version = DefinitionVersion(FIRST);
        let stored = tx
            .one::<(Vec<u8>, String)>(sql::DEFINITION_OF, &[Arg::Text(&lr)])
            .await?;
        let stored = match stored {
            Some((stored, _)) => Some((stored_digest(stored)?, ())),
            None => None,
        };
        match claim(stored, &digest) {
            Claim::Same(()) => return Ok(Step::Same(version)),
            Claim::Conflict => return Ok(Step::Conflict),
            Claim::Fresh => {}
        }
        let (attempt,) = tx
            .one::<(String,)>(
                sql::MINTED_BY,
                &[Arg::Text(&lr), Arg::Text(self.org.as_str())],
            )
            .await?
            .ok_or(StoreError::Defect("define without reserve"))?;
        let change = Uuid::new_v4().to_string();
        let at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
        tx.exec(
            sql::INSERT_CHANGE,
            &[
                Arg::Text(&change),
                Arg::Text(self.org.as_str()),
                Arg::Text(&attempt),
                Arg::Bytes(self.lr.0.as_bytes()),
                Arg::Bytes(&digest.0),
                Arg::Text(&at),
                Arg::Bytes(&[]),
            ],
        )
        .await?;
        tx.exec(
            sql::INSERT_DEFINITION,
            &[
                Arg::Text(&lr),
                Arg::Int(1),
                Arg::Bytes(&self.body),
                Arg::Bytes(&digest.0),
                Arg::Null,
                Arg::Text(&change),
                Arg::Text(&at),
            ],
        )
        .await?;
        for (ord, typed) in (0_i64..).zip(&self.refs) {
            let target = match typed.target {
                RefTarget::Existing(target) => Some(target.0.to_string()),
                RefTarget::OrgLedger => None,
            };
            tx.exec(
                sql::INSERT_REF,
                &[
                    Arg::Text(&lr),
                    Arg::Int(1),
                    Arg::Int(ord),
                    Arg::Text(typed.kind.as_str()),
                    target.as_deref().into(),
                    Arg::Bytes(&typed.detail),
                ],
            )
            .await?;
        }
        tx.exec(
            sql::INSERT_DECLARED,
            &[
                Arg::Text(&lr),
                Arg::Int(1),
                Arg::Int(i64::from(FORMAT_V1)),
                Arg::Bytes(&self.declared),
                Arg::Bytes(&Digest::of(&self.declared).0),
            ],
        )
        .await?;
        let frozen = self.schema.encode();
        tx.exec(
            sql::INSERT_SCHEMA,
            &[
                Arg::Text(&lr),
                Arg::Int(1),
                Arg::Int(i64::from(FORMAT_V1)),
                Arg::Bytes(&frozen),
                Arg::Bytes(&Digest::of(&frozen).0),
                Arg::Int(i64::from(self.schema.max_column_id.0)),
                Arg::Null,
                Arg::Text(&change),
            ],
        )
        .await?;
        Ok(Step::Written(version))
    }
}

#[async_trait]
impl Transition for Publish {
    type Out = Step<Version>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let lr = self.lr.0.to_string();
        let version = Version(FIRST);
        if tx
            .one::<(i32,)>(sql::VERSION_ONE, &[Arg::Text(&lr)])
            .await?
            .is_some()
        {
            return Ok(Step::Same(version));
        }
        let (_, change) = tx
            .one::<(Vec<u8>, String)>(sql::DEFINITION_OF, &[Arg::Text(&lr)])
            .await?
            .ok_or(StoreError::Defect("publish without define"))?;
        let (attempt,) = tx
            .one::<(String,)>(
                sql::MINTED_BY,
                &[Arg::Text(&lr), Arg::Text(self.org.as_str())],
            )
            .await?
            .ok_or(StoreError::Defect("publish without reserve"))?;
        let (epoch,) = tx
            .one::<(i64,)>(sql::EPOCH, &[])
            .await?
            .ok_or(StoreError::Defect("fence row missing"))?;
        let at = tx.now().to_rfc3339_opts(SecondsFormat::Micros, true);
        let attempt_ref = format!("{attempt}@{epoch}");
        tx.exec(
            sql::INSERT_VERSION,
            &[
                Arg::Text(&lr),
                Arg::Int(1),
                Arg::Text(&change),
                Arg::Text("Declare"),
                Arg::Text("Generation"),
                Arg::Int(1),
                Arg::Int(1),
                Arg::Null,
                Arg::Text("Declare/DirectDeclare"),
                Arg::Bytes(&[]),
                Arg::Text(SUBMITTED_BY),
                Arg::Text(&attempt_ref),
                Arg::Text(&at),
            ],
        )
        .await?;
        let live = tx
            .exec(sql::LIVE, &[Arg::Text(&lr), Arg::Text(&change)])
            .await?;
        if live != 1 {
            return Err(StoreError::Defect("publish lr state"));
        }
        Ok(Step::Written(version))
    }
}

#[async_trait]
impl Transition for Alter {
    type Out = Step<Version>;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let org = self.org.as_str();
        let id = self.lr.0.to_string();
        let live = tx
            .one::<(String, String, Option<String>)>(
                sql::TABLE_OF,
                &[Arg::Text(&id), Arg::Text(org)],
            )
            .await?;
        if !matches!(live, Some((ref state, ..)) if state == "Live") {
            return Ok(Step::Conflict);
        }
        let (version, binding, definition, schema, committed) = tx
            .one::<(i64, String, i64, Option<i64>, String)>(sql::LATEST_VERSION, &[Arg::Text(&id)])
            .await?
            .ok_or(StoreError::Defect("alter without a version"))?;
        let schema = schema.ok_or(StoreError::Defect("alter without a schema"))?;
        let frozen = self.schema.encode();
        let digest = Digest::of(&frozen);
        let next_schema = i64::from(self.schema.schema_version.0.get());
        if binding != "Generation" || self.schema.table_id != self.lr {
            return Ok(Step::Conflict);
        }
        if i64::from(self.base.0.get()) != version {
            let held = tx
                .one::<(Vec<u8>,)>(sql::SCHEMA_DIGEST, &[Arg::Text(&id), Arg::Int(next_schema)])
                .await?;
            let held = held.map(|(bytes,)| stored_digest(bytes)).transpose()?;
            let same = schema == next_schema && held == Some(digest);
            let latest = u32::try_from(version)
                .ok()
                .and_then(NonZeroU32::new)
                .ok_or(StoreError::Defect("alter version"))?;
            return Ok(if same {
                Step::Same(Version(latest))
            } else {
                Step::Conflict
            });
        }
        if next_schema != schema + 1
            || self
                .schema
                .base_schema_version
                .map(|v| i64::from(v.0.get()))
                != Some(schema)
        {
            return Err(StoreError::Defect("alter schema version"));
        }
        let next_definition = definition + 1;
        let (body,) = tx
            .one::<(Vec<u8>,)>(
                sql::DEFINITION_BODY,
                &[Arg::Text(&id), Arg::Int(definition)],
            )
            .await?
            .ok_or(StoreError::Defect("alter without a definition"))?;
        let body_digest = Digest::of(&body);
        let attempt = insert_attempt(tx, org, &digest.0).await?;
        let change = Uuid::new_v4().to_string();
        let at = committed_after(tx.now(), &committed)?;
        let (epoch,) = tx
            .one::<(i64,)>(sql::EPOCH, &[])
            .await?
            .ok_or(StoreError::Defect("fence row missing"))?;
        tx.exec(
            sql::INSERT_CHANGE,
            &[
                Arg::Text(&change),
                Arg::Text(org),
                Arg::Text(&attempt),
                Arg::Bytes(self.lr.0.as_bytes()),
                Arg::Bytes(&digest.0),
                Arg::Text(&at),
                Arg::Bytes(&[]),
            ],
        )
        .await?;
        tx.exec(
            sql::INSERT_DEFINITION,
            &[
                Arg::Text(&id),
                Arg::Int(next_definition),
                Arg::Bytes(&body),
                Arg::Bytes(&body_digest.0),
                Arg::Int(definition),
                Arg::Text(&change),
                Arg::Text(&at),
            ],
        )
        .await?;
        tx.exec(
            sql::INSERT_DECLARED,
            &[
                Arg::Text(&id),
                Arg::Int(next_definition),
                Arg::Int(i64::from(FORMAT_V1)),
                Arg::Bytes(&self.declared),
                Arg::Bytes(&Digest::of(&self.declared).0),
            ],
        )
        .await?;
        tx.exec(
            sql::INSERT_SCHEMA,
            &[
                Arg::Text(&id),
                Arg::Int(next_schema),
                Arg::Int(i64::from(FORMAT_V1)),
                Arg::Bytes(&frozen),
                Arg::Bytes(&digest.0),
                Arg::Int(i64::from(self.schema.max_column_id.0)),
                Arg::Int(schema),
                Arg::Text(&change),
            ],
        )
        .await?;
        let attempt_ref = format!("{attempt}@{epoch}");
        tx.exec(
            sql::INSERT_VERSION,
            &[
                Arg::Text(&id),
                Arg::Int(version + 1),
                Arg::Text(&change),
                Arg::Text("SchemaOnly"),
                Arg::Text("Generation"),
                Arg::Int(next_definition),
                Arg::Int(next_schema),
                Arg::Int(version),
                Arg::Text("Alter/DirectDeclare"),
                Arg::Bytes(&[]),
                Arg::Text(SUBMITTED_BY),
                Arg::Text(&attempt_ref),
                Arg::Text(&at),
            ],
        )
        .await?;
        let next = u32::try_from(version + 1)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(StoreError::Defect("alter version"))?;
        Ok(Step::Written(Version(next)))
    }
}
