// SPDX-License-Identifier: Apache-2.0
//! `StairControl` tonic service: membership + admission (`PHASE1_P1.3_CONTROLLER.md` §5 / §10).
//!
//! Membership is ungated on [`crate::admission::QueueStatus`] so a recovering
//! controller can still accept the fleet. `Subscribe` stays `UNIMPLEMENTED`.
//! gRPC status mapping lives in the `From` impls here and on `AdmissionError`.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use stair_catalog::InstanceBinding;
use stair_control::pb;
use stair_control::pb::control::stair_control_server::{StairControl, StairControlServer};
use stair_control::{ResourceGroup, WorkerId};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};

use crate::admission::{AdmissionGate, request_deadline};
use crate::credentials::{AccessTokenService, Caller, CallerKind, CredentialService, caller, only};
use crate::org::Tenancy;
use crate::registry::{
    Activated, HostAddress, InvalidHost, Registered, UnknownWorker, WorkerEvent, WorkerEvents,
    WorkerRegistry,
};
use crate::table::TableReads;
use crate::usage::UsageService;

/// Serves membership, admission and Stair Table reads.
pub struct StairControlService {
    registry: Arc<WorkerRegistry>,
    events: WorkerEvents,
    heartbeat_interval_millis: u64,
    gate: AdmissionGate,
    tables: Option<TableReads>,
    lake_engine: bool,
    files: bool,
    credentials: Option<CredentialService>,
    access_tokens: Option<AccessTokenService>,
    usage: Option<UsageService>,
    tenancy: Tenancy,
    /// The one org of a single-org installation.
    binding: Option<Arc<dyn InstanceBinding>>,
    over_limit: Arc<AtomicBool>,
}

impl fmt::Debug for StairControlService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StairControlService")
            .field("heartbeat_interval_millis", &self.heartbeat_interval_millis)
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

impl StairControlService {
    /// `heartbeat_interval` is echoed in `RegisterWorkerResponse` and must match the sweeper period.
    pub fn new(
        registry: Arc<WorkerRegistry>,
        events: WorkerEvents,
        heartbeat_interval: Duration,
        gate: AdmissionGate,
    ) -> Self {
        Self {
            registry,
            events,
            heartbeat_interval_millis: u64::try_from(heartbeat_interval.as_millis())
                .unwrap_or(u64::MAX),
            gate,
            tables: None,
            lake_engine: false,
            files: false,
            credentials: None,
            access_tokens: None,
            usage: None,
            tenancy: Tenancy::SingleOrg,
            binding: None,
            over_limit: Arc::default(),
        }
    }

    /// The installation's tenancy, delivered on `GetInstanceConfig` (P13.7 A4-D9). Single-org
    /// with no binding until then.
    #[must_use]
    pub(crate) fn with_tenancy(
        mut self,
        tenancy: Tenancy,
        binding: Option<Arc<dyn InstanceBinding>>,
        over_limit: Arc<AtomicBool>,
    ) -> Self {
        self.tenancy = tenancy;
        self.binding = binding;
        self.over_limit = over_limit;
        self
    }

    /// Attach the credential RPCs (P12.44). Without them each answers `FAILED_PRECONDITION`.
    #[must_use]
    pub(crate) fn with_credentials(mut self, credentials: CredentialService) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Attach the access-token RPCs (P17.4). Without them each answers `FAILED_PRECONDITION`.
    #[must_use]
    pub(crate) fn with_access_tokens(mut self, access_tokens: AccessTokenService) -> Self {
        self.access_tokens = Some(access_tokens);
        self
    }

    fn access_tokens(&self) -> Result<&AccessTokenService, Status> {
        self.access_tokens
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("access token store is not attached"))
    }

    fn credentials(&self) -> Result<&CredentialService, Status> {
        self.credentials
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("credential store is not attached"))
    }

    /// Attach the usage RPCs (P20.1). Without them each answers `FAILED_PRECONDITION`.
    #[must_use]
    pub(crate) fn with_usage(mut self, usage: UsageService) -> Self {
        self.usage = Some(usage);
        self
    }

    fn usage(&self) -> Result<&UsageService, Status> {
        self.usage
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("usage store is not attached"))
    }

    /// The instance Lake flag (`STAIR_LAKE_ENGINE`), delivered on `RegisterWorker` and
    /// `GetInstanceConfig` (P13.1 D18, D19).
    #[must_use]
    pub fn with_lake_engine(mut self, lake_engine: bool) -> Self {
        self.lake_engine = lake_engine;
        self
    }

    /// The instance files flag (`STAIR_FILES`), delivered on `GetInstanceConfig` (Phase 15 PD3).
    #[must_use]
    pub fn with_files(mut self, files: bool) -> Self {
        self.files = files;
        self
    }

    /// Attach the `GetStairTable` and `ListStairTables` reads. Without them both
    /// answer `FAILED_PRECONDITION`.
    #[must_use]
    pub fn with_tables(mut self, tables: TableReads) -> Self {
        self.tables = Some(tables);
        self
    }

    /// Wrap for `Server::add_service`.
    pub fn into_server(self) -> StairControlServer<Self> {
        StairControlServer::new(self)
    }
}

impl From<UnknownWorker> for Status {
    fn from(err: UnknownWorker) -> Self {
        Self::not_found(err.to_string())
    }
}

impl From<InvalidHost> for Status {
    fn from(err: InvalidHost) -> Self {
        Self::invalid_argument(err.to_string())
    }
}

fn tables_detached() -> Status {
    Status::failed_precondition("table catalog is not attached")
}

#[tonic::async_trait]
impl StairControl for StairControlService {
    /// Required by the generated trait; body is unimplemented for Phase 1.
    type SubscribeStream = ReceiverStream<Result<pb::catalog::CatalogEvent, Status>>;

    async fn register_worker(
        &self,
        request: Request<pb::control::RegisterWorkerRequest>,
    ) -> Result<Response<pb::control::RegisterWorkerResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        let req = request.into_inner();
        let host = HostAddress::try_from(req.host.ok_or(InvalidHost::Missing)?)?;

        let registered = self.registry.register(
            host,
            req.slots,
            ResourceGroup::new(req.resource_group),
            req.version,
        );
        let query_port = u16::try_from(req.query_port)
            .map_err(|_| Status::invalid_argument("query port is out of range"))?;
        self.registry.set_query_port(
            registered.worker_id(),
            (query_port != 0).then_some(query_port),
        )?;
        let worker_secret = self.registry.issue_secret(registered.worker_id())?;
        if let Registered::Reused(worker_id) = registered {
            self.events.emit(WorkerEvent::Expired(worker_id)).await;
        }

        Ok(Response::new(pb::control::RegisterWorkerResponse {
            worker_id: registered.worker_id().get(),
            heartbeat_interval_millis: self.heartbeat_interval_millis,
            lake_engine: self.lake_engine,
            worker_secret,
        }))
    }

    async fn get_instance_config(
        &self,
        request: Request<pb::control::GetInstanceConfigRequest>,
    ) -> Result<Response<pb::control::GetInstanceConfigResponse>, Status> {
        let mut reply = pb::control::GetInstanceConfigResponse {
            files: self.files,
            ..Default::default()
        };
        if self.lake_engine && !request.get_ref().tenancy_only {
            reply.lake_engine = true;
            reply.query_address = self
                .registry
                .query_address()
                .ok_or_else(|| Status::unavailable("no worker serves queries yet"))?;
        }
        self.tenancy
            .describe(self.binding.as_deref(), &self.over_limit, &mut reply)
            .await?;
        Ok(Response::new(reply))
    }

    async fn activate_worker(
        &self,
        request: Request<pb::control::ActivateWorkerRequest>,
    ) -> Result<Response<pb::control::ActivateWorkerResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        let worker_id = WorkerId::new(request.into_inner().worker_id);

        if matches!(self.registry.activate(worker_id)?, Activated::Transitioned) {
            self.events.emit(WorkerEvent::Activated(worker_id)).await;
        }

        Ok(Response::new(pb::control::ActivateWorkerResponse {}))
    }

    async fn heartbeat(
        &self,
        request: Request<pb::control::HeartbeatRequest>,
    ) -> Result<Response<pb::control::HeartbeatResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        let worker_id = WorkerId::new(request.get_ref().worker_id);
        // P13.11 D6. A worker registers again on `NOT_FOUND` alone, so a refusal answers that.
        match caller(&request, &self.registry) {
            Ok(Caller::Worker(proven)) if proven == worker_id => {}
            _ => return Err(UnknownWorker(worker_id).into()),
        }
        self.registry.heartbeat(worker_id)?;

        Ok(Response::new(pb::control::HeartbeatResponse {}))
    }

    async fn set_schedulable(
        &self,
        request: Request<pb::control::SetSchedulableRequest>,
    ) -> Result<Response<pb::control::SetSchedulableResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        let req = request.into_inner();
        self.registry
            .set_schedulable(WorkerId::new(req.worker_id), req.schedulable)?;

        Ok(Response::new(pb::control::SetSchedulableResponse {}))
    }

    async fn apply_pipeline(
        &self,
        request: Request<pb::control::ApplyPipelineRequest>,
    ) -> Result<Response<pb::control::ApplyPipelineResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        // Foreground timeout is the call's gRPC deadline.
        let deadline = request_deadline(request.metadata());
        let revision = self
            .gate
            .apply_pipeline_public(request.into_inner(), deadline)
            .await?;

        Ok(Response::new(pb::control::ApplyPipelineResponse {
            revision: revision.get(),
        }))
    }

    async fn drop_pipeline(
        &self,
        request: Request<pb::control::DropPipelineRequest>,
    ) -> Result<Response<pb::control::DropPipelineResponse>, Status> {
        only(&request, CallerKind::Worker)?;
        self.gate.drop_pipeline_public(request.into_inner()).await?;

        Ok(Response::new(pb::control::DropPipelineResponse {}))
    }

    /// Retired (P4.19 D6): every call is refused. Reads no field, touches no sequencer.
    async fn declare_lakehouse_table(
        &self,
        _request: Request<pb::control::DeclareLakehouseTableRequest>,
    ) -> Result<Response<pb::control::DeclareLakehouseTableResponse>, Status> {
        Err(Status::unimplemented(
            "DeclareLakehouseTable is retired; declare tables in the org document",
        ))
    }

    async fn get_stair_table(
        &self,
        request: Request<pb::control::GetStairTableRequest>,
    ) -> Result<Response<pb::control::GetStairTableResponse>, Status> {
        let tables = self.tables.as_ref().ok_or_else(tables_detached)?;
        tables.get(request.into_inner()).await.map(Response::new)
    }

    async fn list_stair_tables(
        &self,
        request: Request<pb::control::ListStairTablesRequest>,
    ) -> Result<Response<pb::control::ListStairTablesResponse>, Status> {
        let tables = self.tables.as_ref().ok_or_else(tables_detached)?;
        tables.list(request.into_inner()).await.map(Response::new)
    }

    async fn org_exists(
        &self,
        request: Request<pb::control::OrgExistsRequest>,
    ) -> Result<Response<pb::control::OrgExistsResponse>, Status> {
        let tables = self.tables.as_ref().ok_or_else(tables_detached)?;
        tables.exists(request.into_inner()).await.map(Response::new)
    }

    async fn get_role_credential(
        &self,
        request: Request<pb::control::GetRoleCredentialRequest>,
    ) -> Result<Response<pb::control::GetRoleCredentialResponse>, Status> {
        self.credentials()?.get_role_credential(request).await
    }

    async fn get_query_token(
        &self,
        request: Request<pb::control::GetQueryTokenRequest>,
    ) -> Result<Response<pb::control::GetQueryTokenResponse>, Status> {
        self.credentials()?.get_query_token(request).await
    }

    async fn get_runtime_key(
        &self,
        request: Request<pb::control::GetRuntimeKeyRequest>,
    ) -> Result<Response<pb::control::GetRuntimeKeyResponse>, Status> {
        self.credentials()?.get_runtime_key(request).await
    }

    async fn list_token_hashes(
        &self,
        request: Request<pb::control::ListTokenHashesRequest>,
    ) -> Result<Response<pb::control::ListTokenHashesResponse>, Status> {
        self.credentials()?.list_token_hashes(request).await
    }

    async fn mint_service_token(
        &self,
        request: Request<pb::control::MintServiceTokenRequest>,
    ) -> Result<Response<pb::control::MintServiceTokenResponse>, Status> {
        self.credentials()?.mint_service_token(request).await
    }

    async fn list_service_tokens(
        &self,
        request: Request<pb::control::ListServiceTokensRequest>,
    ) -> Result<Response<pb::control::ListServiceTokensResponse>, Status> {
        self.credentials()?.list_service_tokens(request).await
    }

    async fn revoke_service_token(
        &self,
        request: Request<pb::control::RevokeServiceTokenRequest>,
    ) -> Result<Response<pb::control::RevokeServiceTokenResponse>, Status> {
        self.credentials()?.revoke_service_token(request).await
    }

    async fn create_access_token(
        &self,
        request: Request<pb::control::CreateAccessTokenRequest>,
    ) -> Result<Response<pb::control::CreateAccessTokenResponse>, Status> {
        self.access_tokens()?.create_access_token(request).await
    }

    async fn list_access_tokens(
        &self,
        request: Request<pb::control::ListAccessTokensRequest>,
    ) -> Result<Response<pb::control::ListAccessTokensResponse>, Status> {
        self.access_tokens()?.list_access_tokens(request).await
    }

    async fn revoke_access_token(
        &self,
        request: Request<pb::control::RevokeAccessTokenRequest>,
    ) -> Result<Response<pb::control::RevokeAccessTokenResponse>, Status> {
        self.access_tokens()?.revoke_access_token(request).await
    }

    async fn get_access_token(
        &self,
        request: Request<pb::control::GetAccessTokenRequest>,
    ) -> Result<Response<pb::control::GetAccessTokenResponse>, Status> {
        self.access_tokens()?.get_access_token(request).await
    }

    async fn report_usage(
        &self,
        request: Request<pb::control::ReportUsageRequest>,
    ) -> Result<Response<pb::control::ReportUsageResponse>, Status> {
        self.usage()?.report_usage(request).await
    }

    async fn get_usage(
        &self,
        request: Request<pb::control::GetUsageRequest>,
    ) -> Result<Response<pb::control::GetUsageResponse>, Status> {
        self.usage()?.get_usage(request).await
    }

    async fn subscribe(
        &self,
        _request: Request<pb::control::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented(
            "Subscribe is not part of Phase 1: the catalog bell is in-process",
        ))
    }
}

#[cfg(test)]
#[path = "membership_tests.rs"]
mod tests;
