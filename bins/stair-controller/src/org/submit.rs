// SPDX-License-Identifier: Apache-2.0
//! One path for a new, a repeated and a cut deploy (P13.11 D15, PD5, PD6): a record before
//! the first change, the result at the end, and the loop that finishes what was cut.

use std::time::Duration;

use stair_catalog::{
    Creation, DeployId, DeployRecord, DeployResult, DeployState, OrgDocumentError, OrgId,
};
use stair_control::pb::org::{ApplyOrgDocumentRequest, ApplyOrgDocumentResponse};
use stair_control::pb::{decode_stored, encode_stored};
use stair_rt::CancellationToken;
use tokio::time::Instant;
use tonic::metadata::MetadataValue;
use tonic::{Code, Status};
use uuid::Uuid;

use super::service::{
    Call, Prepared, StairOrgService, accept, document_status, execute, is_catalog_lost,
};
use super::synced::OrgPermit;
use crate::admission::{BOOTING, QueueStatus, RECOVERING};

/// The deploy cut this many times is stored as failed, so one that crashes the controller does
/// not do so for ever.
const MAX_CUTS: u32 = 3;
/// How often a running leader finishes what a catalog error left behind.
const FINISH_EVERY: Duration = Duration::from_secs(60);
/// How often the loop looks again while admission is closed: a run would be refused.
const ADMISSION_POLL: Duration = Duration::from_millis(100);

/// What the wire message and its deadline say about one deploy.
pub(super) struct Sent {
    pub(super) id: DeployId,
    pub(super) org: String,
    /// `by` of the request: the principal that the Table API authenticated.
    pub(super) caller: String,
    pub(super) request: ApplyOrgDocumentRequest,
    /// The time the call has.
    pub(super) limit: Duration,
}

/// `Err(Unsettled)`: nothing is known about the deploy, so the sender asks again.
pub(super) type Settled = Result<Result<ApplyOrgDocumentResponse, Status>, Unsettled>;

#[derive(Debug)]
pub(super) struct Unsettled;

impl From<Unsettled> for Status {
    fn from(_: Unsettled) -> Self {
        Status::unavailable("the deploy is unfinished; send it again")
    }
}

impl From<OrgDocumentError> for Unsettled {
    fn from(error: OrgDocumentError) -> Self {
        // Logs a backend failure.
        drop(document_status(error));
        Self
    }
}

/// Which refusals `prepare` applies. A resumed deploy was accepted before, so the checks that
/// compare with the previous document are not made again: its own half-done state would answer
/// them differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Basis {
    New,
    Resumed,
}

/// The sender's id of one deploy. A sender without one gets one, so its deploy is still
/// finished.
///
/// # Errors
///
/// `InvalidArgument` for a `deploy_id` that is not a UUID.
pub(super) fn deploy_id(raw: &str) -> Result<DeployId, Status> {
    if raw.is_empty() {
        return Ok(DeployId::new(Uuid::new_v4()));
    }
    Uuid::parse_str(raw)
        .map(DeployId::new)
        .map_err(|_| Status::invalid_argument("deploy_id is not a UUID"))
}

/// The wire answer. A settled failure carries `stair-deploy: done`, so its sender stops.
pub(super) fn reply(outcome: Settled) -> Result<ApplyOrgDocumentResponse, Status> {
    match outcome {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(mut status)) => {
            status
                .metadata_mut()
                .insert("stair-deploy", MetadataValue::from_static("done"));
            Err(status)
        }
        Err(unsettled) => Err(unsettled.into()),
    }
}

/// Answers a repeated deploy, finishes a cut one, or records and runs a new one, under the org
/// lock and one session permit. A run never calls this.
pub(super) async fn submit(service: &StairOrgService, sent: Sent) -> Settled {
    let deadline = Instant::now() + sent.limit;
    let _guard = service.gate.org_locks().acquire(&sent.org).await;
    let mut permit = None;
    place(service, &mut permit).await?;
    if let Some(record) = service.deploys.find(sent.id).await? {
        if record.caller != sent.caller || record.org.as_str() != sent.org {
            return Ok(Err(other_deploy()));
        }
        return resume(service, &mut permit, record).await;
    }
    let org = OrgId::new(&sent.org);
    for record in service.deploys.unfinished(Some(&org)).await? {
        // Its own failure is its sender's answer, not this one's.
        let _ = resume(service, &mut permit, record).await?;
    }
    let record = DeployRecord {
        id: sent.id,
        org,
        caller: sent.caller,
        request: encode_stored(&sent.request),
        creation: None,
        limit: sent.limit,
        state: DeployState::Unfinished { cuts: 0 },
    };
    place(service, &mut permit).await?;
    let (call, prepared) = match accepted_call(service, &record, deadline, Basis::New).await {
        Ok(accepted) => accepted,
        // A refusal settles the request without a record.
        Err(status) => return verdict(service, &record.org, Err(status)),
    };
    service.deploys.begin(&record).await?;
    let result = execute(service, &mut permit, call, prepared).await;
    settle(service, &record, result).await
}

/// Takes a session place when none is held: a run that gave its place back while a table was
/// held may not have got one again.
async fn place(service: &StairOrgService, permit: &mut Option<OrgPermit>) -> Result<(), Unsettled> {
    if permit.is_none() {
        let next = service.org_session_permit().await;
        *permit = Some(next.map_err(|_| Unsettled)?);
    }
    Ok(())
}

/// The record of a new project's first deploy, which applies the empty document.
pub(super) fn creation_record(
    id: DeployId,
    org: &OrgId,
    caller: &str,
    first_admin: Option<String>,
    document: &str,
    limit: Duration,
) -> DeployRecord {
    let request = ApplyOrgDocumentRequest {
        org_id: org.as_str().to_owned(),
        document: document.to_owned(),
        by: caller.to_owned(),
        base_revision: None,
        deploy: false,
        source_destination: false,
        deploy_id: id.get().to_string(),
    };
    DeployRecord {
        id,
        org: org.clone(),
        caller: caller.to_owned(),
        request: encode_stored(&request),
        creation: Some(Creation { first_admin }),
        limit,
        state: DeployState::Unfinished { cuts: 0 },
    }
}

/// Answers a recorded creation. The call that reserved it (`reserved_here`) makes the first
/// run, unless the loop got there between the creator's lock and the org's. Any other call is
/// the request sent again.
pub(super) async fn run_creation(
    service: &StairOrgService,
    id: DeployId,
    org: &OrgId,
    reserved_here: bool,
) -> Settled {
    let _guard = service.gate.org_locks().acquire(org.as_str()).await;
    let mut permit = None;
    place(service, &mut permit).await?;
    let record = service.deploys.find(id).await?.ok_or(Unsettled)?;
    if reserved_here && record.state == (DeployState::Unfinished { cuts: 0 }) {
        return run(service, &mut permit, &record, Basis::New).await;
    }
    resume(service, &mut permit, record).await
}

/// The stored result, or the deploy run once more. The caller holds the org lock and a permit.
async fn resume(
    service: &StairOrgService,
    permit: &mut Option<OrgPermit>,
    record: DeployRecord,
) -> Settled {
    if let DeployState::Done(result) = &record.state {
        return Ok(stored(result));
    }
    // A closed gate would refuse the run, and the run would count as a cut.
    if service.gate.handle().status() != QueueStatus::Ready {
        return Err(Unsettled);
    }
    if service.deploys.resume(record.id).await? >= MAX_CUTS {
        let cut = Status::aborted("the deploy was cut three times");
        return settle(service, &record, Err(cut)).await;
    }
    run(service, permit, &record, Basis::Resumed).await
}

/// One run of a recorded deploy, with its full time limit.
async fn run(
    service: &StairOrgService,
    permit: &mut Option<OrgPermit>,
    record: &DeployRecord,
    basis: Basis,
) -> Settled {
    place(service, permit).await?;
    let deadline = Instant::now() + record.limit;
    let result = match accepted_call(service, record, deadline, basis).await {
        Ok((call, prepared)) => execute(service, permit, call, prepared).await,
        Err(status) => Err(status),
    };
    settle(service, record, result).await
}

/// The call of a record and what its checks decided. Writes nothing.
async fn accepted_call(
    service: &StairOrgService,
    record: &DeployRecord,
    deadline: Instant,
    basis: Basis,
) -> Result<(Call, Prepared), Status> {
    let call = call_of(service, record, deadline)?;
    let prepared = accept(service, &call, basis).await?;
    Ok((call, prepared))
}

/// Decodes the stored request as a new one is decoded.
fn call_of(
    service: &StairOrgService,
    record: &DeployRecord,
    deadline: Instant,
) -> Result<Call, Status> {
    let request: ApplyOrgDocumentRequest = decode_stored(&record.request)
        .map_err(|_| Status::internal("stored deploy request does not decode"))?;
    let mut call = service.decode_call(
        record.org.as_str(),
        deadline,
        request.document,
        record.caller.clone(),
        request.base_revision,
    )?;
    call.deploy = request.deploy;
    call.source_destination = request.source_destination;
    call.first_admin = record
        .creation
        .as_ref()
        .and_then(|creation| creation.first_admin.clone());
    Ok(call)
}

/// A catalog error and a closed gate say nothing about the deploy.
pub(super) fn says_nothing(status: &Status) -> bool {
    is_catalog_lost(status)
        || (status.code() == Code::Unavailable && [BOOTING, RECOVERING].contains(&status.message()))
}

/// Whether `result` settles the deploy. A leader that lost the lead may not call it failed.
fn verdict(
    service: &StairOrgService,
    org: &OrgId,
    result: Result<ApplyOrgDocumentResponse, Status>,
) -> Settled {
    let Err(status) = &result else {
        return Ok(result);
    };
    // A3-D3: one outcome line per failed apply.
    tracing::warn!(org = org.as_str(), code = ?status.code(), "apply failed");
    if says_nothing(status) || service.lost.is_cancelled() {
        return Err(Unsettled);
    }
    Ok(result)
}

/// Stores a settled result. Its sender gets it only once it is stored.
async fn settle(
    service: &StairOrgService,
    record: &DeployRecord,
    result: Result<ApplyOrgDocumentResponse, Status>,
) -> Settled {
    let result = verdict(service, &record.org, result)?;
    if result.is_err() {
        service.release_unstored(&record.org).await;
    }
    let encoded = match &result {
        Ok(response) => DeployResult::Ok(encode_stored(response)),
        Err(status) => failure(status.code(), status.message()),
    };
    service.deploys.finish(record.id, &encoded).await?;
    Ok(result)
}

fn failure(code: Code, message: &str) -> DeployResult {
    DeployResult::Err {
        code: code as i32,
        message: message.to_owned(),
    }
}

fn stored(result: &DeployResult) -> Result<ApplyOrgDocumentResponse, Status> {
    match result {
        DeployResult::Ok(reply) => decode_stored(reply)
            .map_err(|_| Status::internal("stored deploy reply does not decode")),
        DeployResult::Err { code, message } => {
            Err(Status::new(Code::from_i32(*code), message.clone()))
        }
    }
}

/// The id is known for another caller, org or kind of request.
pub(super) fn other_deploy() -> Status {
    Status::invalid_argument("deploy_id belongs to another deploy")
}

/// Fails every unfinished deploy of an org that is about to be dropped, so the loop cannot build
/// it again. The caller holds the org lock and has changed nothing yet.
///
/// # Errors
///
/// `catalog_lost` when the records cannot be read or written.
pub(super) async fn fail_unfinished(service: &StairOrgService, org: &OrgId) -> Result<(), Status> {
    let dropped = failure(Code::FailedPrecondition, "project dropped");
    let unfinished = service.deploys.unfinished(Some(org)).await;
    for record in unfinished.map_err(document_status)? {
        service
            .deploys
            .finish(record.id, &dropped)
            .await
            .map_err(document_status)?;
    }
    Ok(())
}

/// The one line of a takeover (P13.11): how long it took and what it finished. `Lead::admit`
/// logs the sessions it ended.
pub(crate) fn log_takeover(began: Instant, finished: u32) {
    let took_ms = u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX);
    tracing::info!(took_ms, finished, "took the lead and finished cut deploys");
}

/// Finishes every cut deploy, at the start of a generation and once a minute, until `stop`.
pub(crate) async fn finish_cut_deploys(
    service: StairOrgService,
    takeover_began: Instant,
    stop: CancellationToken,
) {
    let mut takeover = Some(takeover_began);
    let mut wait = Duration::ZERO;
    loop {
        tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = tokio::time::sleep(wait) => {}
        }
        if service.gate.handle().status() != QueueStatus::Ready {
            wait = ADMISSION_POLL;
            continue;
        }
        let finished = finish_pass(&service, &stop).await;
        match takeover.take() {
            Some(began) => log_takeover(began, finished),
            None if finished > 0 => tracing::info!(finished, "finished cut deploys"),
            None => {}
        }
        wait = FINISH_EVERY;
    }
}

/// One pass over the unfinished records; returns how many it finished.
async fn finish_pass(service: &StairOrgService, stop: &CancellationToken) -> u32 {
    // Over-limit: a cut apply would bind its org or add a live one. It waits for the drop to one.
    if service.is_over_limit() {
        return 0;
    }
    let Ok(records) = service
        .deploys
        .unfinished(None)
        .await
        .map_err(Unsettled::from)
    else {
        return 0;
    };
    let mut finished = 0;
    for record in records {
        if stop.is_cancelled() {
            break;
        }
        let service = service.clone();
        // Its own task, so a run that panics does not end the loop.
        let task = service.running.clone().spawn(async move {
            let _guard = service.gate.org_locks().acquire(record.org.as_str()).await;
            let mut permit = None;
            place(&service, &mut permit).await?;
            // Read again under the lock: a resend may have finished it.
            match service.deploys.find(record.id).await? {
                Some(record) if matches!(record.state, DeployState::Unfinished { .. }) => {
                    resume(&service, &mut permit, record).await.map(|_| 1)
                }
                _ => Ok(0),
            }
        });
        if let Some(Ok(one)) = task.await {
            finished += one;
        }
    }
    finished
}
