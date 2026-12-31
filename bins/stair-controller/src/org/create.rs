// SPDX-License-Identifier: Apache-2.0
//! `CreateOrg` (P17.2 AM-5, PD16, PD17): a generated id, a record under the creator's lock
//! and the create limits, then the plain apply path with the creator as first admin.

use rand::Rng;
use stair_bridge::MAX_PRINCIPAL_ID_BYTES;
use stair_catalog::{DeployRecord, Limits, OrgId, OrgRecord, OrgRecords, Reserved};
use stair_control::pb::org::{CreateOrgRequest, CreateOrgResponse};
use tokio::time::Instant;
use tonic::Status;

use super::service::{StairOrgService, document_status, provenance, request_frame};
use super::submit::{creation_record, deploy_id, other_deploy, reply, run_creation};
use super::tenancy::Tenancy;

/// The most live records `ListOrgs` returns for one organization.
pub(crate) const MAX_LISTED: u32 = 256;
/// The smallest document the apply path accepts.
pub(crate) const EMPTY_DOCUMENT: &str = "{}";

const ID_LETTERS: usize = 20;
const MAX_NAME_CHARS: usize = 64;
const MAX_ORGANIZATION_BYTES: usize = 64;
pub(super) const NO_RECORDS: &str = "org records are not configured";
const NO_CREATE: &str = "this installation holds one org: apply a document to create it";

/// 20 letters a to z from the thread's CSPRNG.
pub(crate) fn generate_org_id() -> String {
    let mut rng = rand::rng();
    (0..ID_LETTERS)
        .map(|_| char::from(rng.random_range(b'a'..=b'z')))
        .collect()
}

/// The creator is `user:<id>` or `service:<name>`, the id 1 to 128 of letters, digits, `_`, `-`.
/// A `service:` creator must be a superadmin. Returns the creator when it is a `user:`.
fn first_admin(creator: &str, superadmin: bool) -> Result<Option<String>, Status> {
    let (is_user, id) = match creator.split_once(':') {
        Some(("user", id)) => (true, id),
        Some(("service", id)) => (false, id),
        _ => {
            return Err(Status::invalid_argument(
                "creator must be user:<id> or service:<name>",
            ));
        }
    };
    let plain = id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if !plain || !(1..=MAX_PRINCIPAL_ID_BYTES).contains(&id.len()) {
        return Err(Status::invalid_argument("creator id is not valid"));
    }
    if !is_user && !superadmin {
        return Err(Status::invalid_argument(
            "a service creator must be a superadmin",
        ));
    }
    Ok(is_user.then(|| creator.to_owned()))
}

// The two `CreateOrg` rules an access token follows too (P17.4 D6). Associated functions, so the
// credentials module reaches them through the exported service type.
impl StairOrgService {
    pub(crate) fn check_name(name: &str) -> Result<(), Status> {
        let chars = name.chars().count();
        if !(1..=MAX_NAME_CHARS).contains(&chars) || name.chars().any(char::is_control) {
            return Err(Status::invalid_argument(
                "name is 1 to 64 characters with no control character",
            ));
        }
        Ok(())
    }

    /// `true` for a `user:<id>` that may be the creator of an org.
    pub(crate) fn is_user_creator(creator: &str) -> bool {
        matches!(first_admin(creator, false), Ok(Some(_)))
    }
}

fn organization(raw: &str) -> Result<Option<String>, Status> {
    if raw.is_empty() {
        return Ok(None);
    }
    let printable = raw.bytes().all(|b| (0x20..=0x7e).contains(&b));
    if !printable || raw.len() > MAX_ORGANIZATION_BYTES {
        return Err(Status::invalid_argument(
            "organization is 1 to 64 printable ASCII bytes",
        ));
    }
    Ok(Some(raw.to_owned()))
}

/// Writes the org record and its creation's deploy record under a new id.
async fn reserve(
    records: &dyn OrgRecords,
    limits: &Limits,
    mut record: OrgRecord,
    deploy: impl Fn(&OrgId) -> DeployRecord,
) -> Result<OrgId, Status> {
    for attempt in 0..2 {
        record.org = OrgId::new(generate_org_id());
        match records
            .reserve(&record, limits, Some(&deploy(&record.org)))
            .await
            .map_err(document_status)?
        {
            Reserved::Inserted => return Ok(record.org),
            Reserved::Cap => return Err(Status::resource_exhausted("org cap")),
            Reserved::Ceiling => {
                tracing::error!("project ceiling reached");
                return Err(Status::resource_exhausted("org ceiling"));
            }
            Reserved::Taken => tracing::warn!(attempt, "generated org id is taken"),
        }
    }
    Err(Status::already_exists("generated org ids collided twice"))
}

/// Validate, lock the creator, then reserve the project with its deploy record, and run that
/// deploy of the empty document with the creator as first admin. A request sent again finds the
/// record and is answered as any repeated deploy. A failed run marks the project dropped in the
/// transaction that stores the failure, so it never counts toward a limit.
pub(super) async fn run_create(
    service: StairOrgService,
    req: CreateOrgRequest,
    deadline: Option<Instant>,
) -> Result<CreateOrgResponse, Status> {
    // A4-D5: self-serve project creation is enterprise only.
    let Tenancy::MultiOrg(limits) = service.tenancy else {
        return Err(Status::unimplemented(NO_CREATE));
    };
    let by = provenance(&req.by)?.to_owned();
    let deadline = request_frame(None, deadline)?;
    StairOrgService::check_name(&req.name)?;
    let organization = organization(&req.organization)?;
    let first_admin = first_admin(&req.creator, req.superadmin)?;
    let id = deploy_id(&req.deploy_id)?;
    let limit = deadline.saturating_duration_since(Instant::now());
    let Some(records) = service.records.clone() else {
        return Err(Status::failed_precondition(NO_RECORDS));
    };
    let limits = if req.superadmin {
        Limits {
            per_creator: None,
            ceiling: None,
        }
    } else {
        limits
    };

    let guard = service
        .gate
        .org_locks()
        .acquire(&format!("creator:{}", req.creator))
        .await;
    let found = service.deploys.find(id).await.map_err(document_status)?;
    let reserved_here = found.is_none();
    let org = match found {
        Some(found) if found.creation.is_some() && found.caller == by => found.org,
        Some(_) => return Err(other_deploy()),
        None => {
            let record = OrgRecord {
                org: OrgId::new(String::new()),
                creator: req.creator,
                name: req.name.clone(),
                organization,
                app: None,
            };
            let deploy = |org: &OrgId| {
                creation_record(id, org, &by, first_admin.clone(), EMPTY_DOCUMENT, limit)
            };
            reserve(records.as_ref(), &limits, record, deploy).await?
        }
    };
    drop(guard);
    reply(run_creation(&service, id, &org, reserved_here).await)?;
    Ok(CreateOrgResponse {
        org_id: org.as_str().to_owned(),
        name: req.name,
    })
}
