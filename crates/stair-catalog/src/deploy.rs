// SPDX-License-Identifier: Apache-2.0
//! The deploy record (P13.11 D15, PD4): what a leader needs to finish a deploy that was cut.
//! Read and written through the fenced authority transaction, as `org_document` is.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use uuid::Uuid;

use crate::db::tx::StoreError;
use crate::db::{Arg, Mode, Transition, Tx};
use crate::org_document::answered;
use crate::org_record::MARK_DROPPED;
use crate::sql_store::SqlJobSpecStore;
use crate::{OrgDocumentError, OrgId};

macro_rules! select_deploy {
    ($filter:literal) => {
        concat!(
            "SELECT id, org, caller, request, creation, first_admin, limit_ms, cuts, code, \
             message, reply FROM deploy WHERE ",
            $filter
        )
    };
}

const FIND: &str = select_deploy!("id = $1");
const UNFINISHED: &str = select_deploy!("finished_at IS NULL");
const UNFINISHED_OF_ORG: &str = select_deploy!("finished_at IS NULL AND org = $1");
// A NULL `finished_at` compares with nothing, so an unfinished record stays.
const DELETE_FINISHED_BEFORE: &str = "DELETE FROM deploy WHERE finished_at < $1";
const INSERT: &str = "INSERT INTO deploy (id, org, caller, request, creation, first_admin, limit_ms) \
     VALUES ($1, $2, $3, $4, $5, $6, $7)";
const ADD_CUT: &str = "UPDATE deploy SET cuts = cuts + 1 WHERE id = $1 AND finished_at IS NULL";
const CUTS: &str = "SELECT cuts FROM deploy WHERE id = $1";
const FINISH_OK: &str = "UPDATE deploy SET reply = $2, finished_at = $3 \
     WHERE id = $1 AND finished_at IS NULL";
const FINISH_ERR: &str = "UPDATE deploy SET code = $2, message = $3, finished_at = $4 \
     WHERE id = $1 AND finished_at IS NULL";
const CREATED_ORG: &str = "SELECT org FROM deploy WHERE id = $1 AND creation = 1";

/// How long a finished record answers a repeated request.
const FINISHED_RETENTION: TimeDelta = TimeDelta::days(1);

/// The id a sender gives one deploy, so a repeated request is known.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeployId(Uuid);

impl DeployId {
    #[must_use]
    pub fn new(id: Uuid) -> Self {
        Self(id)
    }

    #[must_use]
    pub fn get(self) -> Uuid {
        self.0
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct DeployRecord {
    pub id: DeployId,
    pub org: OrgId,
    /// `by` of the request: the principal that the Table API authenticated.
    pub caller: String,
    /// The encoded `ApplyOrgDocumentRequest`. The catalog does not read it.
    pub request: Vec<u8>,
    /// Set for the first deploy of a new project.
    pub creation: Option<Creation>,
    /// The time limit of the call, given in full to each run. Stored in milliseconds.
    pub limit: Duration,
    pub state: DeployState,
}

/// Leaves out `request`: it holds the document, which is never logged.
impl fmt::Debug for DeployRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DeployRecord")
            .field("id", &self.id)
            .field("org", &self.org)
            .field("caller", &self.caller)
            .field("creation", &self.creation)
            .field("limit", &self.limit)
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Creation {
    pub first_admin: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeployState {
    Unfinished { cuts: u32 },
    Done(DeployResult),
}

/// The encoded `ApplyOrgDocumentResponse`, or the code and text of the failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeployResult {
    Ok(Vec<u8>),
    Err { code: i32, message: String },
}

#[async_trait]
pub trait Deploys: Send + Sync + 'static {
    async fn find(&self, id: DeployId) -> Result<Option<DeployRecord>, OrgDocumentError>;

    /// Of one org, or of all. No promised order.
    async fn unfinished(&self, org: Option<&OrgId>) -> Result<Vec<DeployRecord>, OrgDocumentError>;

    /// Writes `record` as unfinished (`state` is not read) and deletes day-old results.
    async fn begin(&self, record: &DeployRecord) -> Result<(), OrgDocumentError>;

    /// Adds one to `cuts` and returns it. An error for an absent or finished record.
    async fn resume(&self, id: DeployId) -> Result<u32, OrgDocumentError>;

    /// Stores the result once. A failed creation also drops its project.
    async fn finish(&self, id: DeployId, result: &DeployResult) -> Result<(), OrgDocumentError>;
}

type Row = (
    String,
    String,
    String,
    Vec<u8>,
    i32,
    Option<String>,
    i64,
    i32,
    Option<i32>,
    Option<String>,
    Option<Vec<u8>>,
);

fn record(row: Row) -> Result<DeployRecord, StoreError> {
    let (id, org, caller, request, creation, first_admin, limit_ms, cuts, code, message, reply) =
        row;
    let id = Uuid::parse_str(&id).map_err(|_| StoreError::Defect("deploy id"))?;
    let limit_ms = u64::try_from(limit_ms).map_err(|_| StoreError::Defect("deploy limit"))?;
    let state = match (reply, code) {
        (Some(reply), _) => DeployState::Done(DeployResult::Ok(reply)),
        (None, Some(code)) => DeployState::Done(DeployResult::Err {
            code,
            message: message.unwrap_or_default(),
        }),
        (None, None) => DeployState::Unfinished {
            cuts: u32::try_from(cuts).map_err(|_| StoreError::Defect("deploy cuts"))?,
        },
    };
    Ok(DeployRecord {
        id: DeployId(id),
        org: OrgId::new(org),
        caller,
        request,
        creation: (creation != 0).then_some(Creation { first_admin }),
        limit: Duration::from_millis(limit_ms),
        state,
    })
}

/// Fixed width, so `finished_at` compares as text.
fn finished_at_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Micros, true)
}

struct Find {
    id: String,
}

struct Unfinished {
    org: Option<String>,
}

struct Begin {
    record: DeployRecord,
}

struct Resume {
    id: String,
}

struct Finish {
    id: String,
    result: DeployResult,
}

#[async_trait]
impl Transition for Find {
    type Out = Option<DeployRecord>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let row = tx.one::<Row>(FIND, &[Arg::Text(&self.id)]).await?;
        row.map(record).transpose()
    }
}

#[async_trait]
impl Transition for Unfinished {
    type Out = Vec<DeployRecord>;
    const MODE: Mode = Mode::Read;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let rows = match &self.org {
            Some(org) => tx.all::<Row>(UNFINISHED_OF_ORG, &[Arg::Text(org)]).await?,
            None => tx.all::<Row>(UNFINISHED, &[]).await?,
        };
        rows.into_iter().map(record).collect()
    }
}

#[async_trait]
impl Transition for Begin {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        insert_unfinished(tx, &self.record).await
    }
}

/// Writes `record` as unfinished and deletes day-old results, in the caller's transaction.
pub(crate) async fn insert_unfinished(
    tx: &mut Tx<'_>,
    record: &DeployRecord,
) -> Result<(), StoreError> {
    let cutoff = finished_at_text(tx.now() - FINISHED_RETENTION);
    tx.exec(DELETE_FINISHED_BEFORE, &[Arg::Text(&cutoff)])
        .await?;
    let id = record.id.0.to_string();
    let creation = record.creation.as_ref();
    let limit = i64::try_from(record.limit.as_millis()).unwrap_or(i64::MAX);
    let args = [
        Arg::Text(&id),
        Arg::Text(record.org.as_str()),
        Arg::Text(&record.caller),
        Arg::Bytes(&record.request),
        Arg::Int(i64::from(creation.is_some())),
        Arg::from(creation.and_then(|creation| creation.first_admin.as_deref())),
        Arg::Int(limit),
    ];
    tx.exec(INSERT, &args).await?;
    Ok(())
}

#[async_trait]
impl Transition for Resume {
    type Out = u32;
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let id = Arg::Text(&self.id);
        if tx.exec(ADD_CUT, &[id]).await? == 0 {
            return Err(StoreError::Defect("no unfinished deploy"));
        }
        let (cuts,) = tx
            .one::<(i32,)>(CUTS, &[id])
            .await?
            .ok_or(StoreError::Defect("no unfinished deploy"))?;
        u32::try_from(cuts).map_err(|_| StoreError::Defect("deploy cuts"))
    }
}

#[async_trait]
impl Transition for Finish {
    type Out = ();
    const MODE: Mode = Mode::Write;

    async fn run(self, tx: &mut Tx<'_>) -> Result<Self::Out, StoreError> {
        let at = finished_at_text(tx.now());
        let id = Arg::Text(&self.id);
        let changed = match &self.result {
            DeployResult::Ok(reply) => {
                let args = [id, Arg::Bytes(reply), Arg::Text(&at)];
                tx.exec(FINISH_OK, &args).await?
            }
            DeployResult::Err { code, message } => {
                if let Some((org,)) = tx.one::<(String,)>(CREATED_ORG, &[id]).await? {
                    tx.exec(MARK_DROPPED, &[Arg::Text(&org)]).await?;
                }
                let code = Arg::Int(i64::from(*code));
                let args = [id, code, Arg::Text(message), Arg::Text(&at)];
                tx.exec(FINISH_ERR, &args).await?
            }
        };
        // An error rolls the mark back too.
        if changed == 0 {
            return Err(StoreError::Defect("no unfinished deploy"));
        }
        Ok(())
    }
}

#[async_trait]
impl Deploys for SqlJobSpecStore {
    async fn find(&self, id: DeployId) -> Result<Option<DeployRecord>, OrgDocumentError> {
        let id = id.0.to_string();
        answered(self.run_fenced(Find { id }).await)
    }

    async fn unfinished(&self, org: Option<&OrgId>) -> Result<Vec<DeployRecord>, OrgDocumentError> {
        let org = org.map(|org| org.as_str().to_owned());
        answered(self.run_fenced(Unfinished { org }).await)
    }

    async fn begin(&self, record: &DeployRecord) -> Result<(), OrgDocumentError> {
        let record = record.clone();
        answered(self.run_fenced(Begin { record }).await)
    }

    async fn resume(&self, id: DeployId) -> Result<u32, OrgDocumentError> {
        let id = id.0.to_string();
        answered(self.run_fenced(Resume { id }).await)
    }

    async fn finish(&self, id: DeployId, result: &DeployResult) -> Result<(), OrgDocumentError> {
        let finish = Finish {
            id: id.0.to_string(),
            result: result.clone(),
        };
        answered(self.run_fenced(finish).await)
    }
}
