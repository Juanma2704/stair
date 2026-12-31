// SPDX-License-Identifier: Apache-2.0
//! A fake `StairControl` for unit tests: it counts role-credential calls, serves one
//! query-token hash set and registers every worker as worker 1. Every other call is
//! `Unimplemented`.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use sha2::{Digest, Sha256};
use stair_control::pb;
use stair_control::pb::control::stair_control_server::{StairControl, StairControlServer};
use stair_control::pb::control::{
    GetRoleCredentialRequest, GetRoleCredentialResponse, ListTokenHashesRequest,
    ListTokenHashesResponse, QueryHash,
};
use stair_control::{Credential, CredentialClient};

pub(crate) use crate::run_log::testing::idle_client;
use tokio::net::TcpListener;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
pub(crate) struct FakeControl {
    role_calls: Arc<AtomicUsize>,
    query_hashes: Arc<Mutex<Vec<QueryHash>>>,
    /// The orgs `OrgExists` knows; `None` answers it `Unimplemented`, as an older controller.
    orgs: Arc<Mutex<Option<BTreeSet<String>>>>,
}

impl FakeControl {
    /// How many `GetRoleCredential` calls the controller answered.
    pub(crate) fn role_calls(&self) -> usize {
        self.role_calls.load(Ordering::SeqCst)
    }

    /// Serves `token` as the query token of `org` in the next hash list.
    pub(crate) fn with_query_token(self, org: &str, token: &str) -> Self {
        self.query_hashes
            .lock()
            .expect("hashes lock")
            .push(QueryHash {
                org_id: org.to_owned(),
                sha256: Sha256::digest(token.as_bytes()).to_vec(),
            });
        self
    }

    /// `OrgExists` knows `org` from now on.
    pub(crate) fn with_org(self, org: &str) -> Self {
        self.orgs
            .lock()
            .expect("orgs lock")
            .get_or_insert_with(BTreeSet::new)
            .insert(org.to_owned());
        self
    }

    /// `OrgExists` no longer knows `org`.
    pub(crate) fn drop_org(&self, org: &str) {
        if let Some(orgs) = self.orgs.lock().expect("orgs lock").as_mut() {
            orgs.remove(org);
        }
    }

    /// A control client of this fake over a local socket.
    pub(crate) async fn controller(&self) -> crate::membership::Controller {
        let channel = self.serve().await;
        crate::membership::controller(channel, &idle_client())
    }

    async fn serve(&self) -> tonic::transport::Channel {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        self.serve_on(listener);
        Endpoint::from_shared(format!("http://{addr}"))
            .expect("endpoint")
            .connect_lazy()
    }

    /// Answers calls on `listener` until the test ends.
    pub(crate) fn serve_on(&self, listener: TcpListener) {
        let server = StairControlServer::new(self.clone());
        tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(server)
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await;
        });
    }

    /// A client of this fake over a local socket. Its hashes are fetched once.
    pub(crate) async fn client(&self) -> CredentialClient {
        let channel = self.serve().await;
        let client = CredentialClient::new(channel, Credential::new("boot".to_owned()));
        client
            .first_hashes(&CancellationToken::new())
            .await
            .expect("first hashes");
        client
    }
}

fn unimplemented<T>(call: &str) -> Result<Response<T>, Status> {
    Err(Status::unimplemented(call.to_owned()))
}

#[tonic::async_trait]
impl StairControl for FakeControl {
    type SubscribeStream = ReceiverStream<Result<pb::catalog::CatalogEvent, Status>>;

    async fn get_role_credential(
        &self,
        request: Request<GetRoleCredentialRequest>,
    ) -> Result<Response<GetRoleCredentialResponse>, Status> {
        self.role_calls.fetch_add(1, Ordering::SeqCst);
        let role = request.into_inner().role;
        Ok(Response::new(GetRoleCredentialResponse {
            password: format!("pw-{role}"),
        }))
    }

    async fn get_runtime_key(
        &self,
        _request: Request<pb::control::GetRuntimeKeyRequest>,
    ) -> Result<Response<pb::control::GetRuntimeKeyResponse>, Status> {
        unimplemented("get_runtime_key")
    }

    async fn list_token_hashes(
        &self,
        _request: Request<ListTokenHashesRequest>,
    ) -> Result<Response<ListTokenHashesResponse>, Status> {
        let query = self.query_hashes.lock().expect("hashes lock").clone();
        Ok(Response::new(ListTokenHashesResponse {
            next: None,
            query,
            service: Vec::new(),
        }))
    }

    async fn register_worker(
        &self,
        _request: Request<pb::control::RegisterWorkerRequest>,
    ) -> Result<Response<pb::control::RegisterWorkerResponse>, Status> {
        Ok(Response::new(pb::control::RegisterWorkerResponse {
            worker_id: 1,
            heartbeat_interval_millis: 1000,
            lake_engine: false,
            worker_secret: "secret".to_owned(),
        }))
    }

    async fn activate_worker(
        &self,
        _request: Request<pb::control::ActivateWorkerRequest>,
    ) -> Result<Response<pb::control::ActivateWorkerResponse>, Status> {
        Ok(Response::new(pb::control::ActivateWorkerResponse::default()))
    }

    async fn heartbeat(
        &self,
        _request: Request<pb::control::HeartbeatRequest>,
    ) -> Result<Response<pb::control::HeartbeatResponse>, Status> {
        unimplemented("heartbeat")
    }

    async fn get_instance_config(
        &self,
        _request: Request<pb::control::GetInstanceConfigRequest>,
    ) -> Result<Response<pb::control::GetInstanceConfigResponse>, Status> {
        unimplemented("get_instance_config")
    }

    async fn set_schedulable(
        &self,
        _request: Request<pb::control::SetSchedulableRequest>,
    ) -> Result<Response<pb::control::SetSchedulableResponse>, Status> {
        unimplemented("set_schedulable")
    }

    async fn apply_pipeline(
        &self,
        _request: Request<pb::control::ApplyPipelineRequest>,
    ) -> Result<Response<pb::control::ApplyPipelineResponse>, Status> {
        unimplemented("apply_pipeline")
    }

    async fn drop_pipeline(
        &self,
        _request: Request<pb::control::DropPipelineRequest>,
    ) -> Result<Response<pb::control::DropPipelineResponse>, Status> {
        unimplemented("drop_pipeline")
    }

    async fn declare_lakehouse_table(
        &self,
        _request: Request<pb::control::DeclareLakehouseTableRequest>,
    ) -> Result<Response<pb::control::DeclareLakehouseTableResponse>, Status> {
        unimplemented("declare_lakehouse_table")
    }

    async fn get_stair_table(
        &self,
        _request: Request<pb::control::GetStairTableRequest>,
    ) -> Result<Response<pb::control::GetStairTableResponse>, Status> {
        unimplemented("get_stair_table")
    }

    async fn list_stair_tables(
        &self,
        _request: Request<pb::control::ListStairTablesRequest>,
    ) -> Result<Response<pb::control::ListStairTablesResponse>, Status> {
        unimplemented("list_stair_tables")
    }

    async fn org_exists(
        &self,
        request: Request<pb::control::OrgExistsRequest>,
    ) -> Result<Response<pb::control::OrgExistsResponse>, Status> {
        let known = self.orgs.lock().expect("orgs lock").clone();
        match known {
            Some(orgs) => Ok(Response::new(pb::control::OrgExistsResponse {
                exists: orgs.contains(&request.into_inner().org_id),
            })),
            None => unimplemented("org_exists"),
        }
    }

    async fn get_query_token(
        &self,
        _request: Request<pb::control::GetQueryTokenRequest>,
    ) -> Result<Response<pb::control::GetQueryTokenResponse>, Status> {
        unimplemented("get_query_token")
    }

    async fn mint_service_token(
        &self,
        _request: Request<pb::control::MintServiceTokenRequest>,
    ) -> Result<Response<pb::control::MintServiceTokenResponse>, Status> {
        unimplemented("mint_service_token")
    }

    async fn list_service_tokens(
        &self,
        _request: Request<pb::control::ListServiceTokensRequest>,
    ) -> Result<Response<pb::control::ListServiceTokensResponse>, Status> {
        unimplemented("list_service_tokens")
    }

    async fn revoke_service_token(
        &self,
        _request: Request<pb::control::RevokeServiceTokenRequest>,
    ) -> Result<Response<pb::control::RevokeServiceTokenResponse>, Status> {
        unimplemented("revoke_service_token")
    }

    async fn create_access_token(
        &self,
        _request: Request<pb::control::CreateAccessTokenRequest>,
    ) -> Result<Response<pb::control::CreateAccessTokenResponse>, Status> {
        unimplemented("create_access_token")
    }

    async fn list_access_tokens(
        &self,
        _request: Request<pb::control::ListAccessTokensRequest>,
    ) -> Result<Response<pb::control::ListAccessTokensResponse>, Status> {
        unimplemented("list_access_tokens")
    }

    async fn revoke_access_token(
        &self,
        _request: Request<pb::control::RevokeAccessTokenRequest>,
    ) -> Result<Response<pb::control::RevokeAccessTokenResponse>, Status> {
        unimplemented("revoke_access_token")
    }

    async fn get_access_token(
        &self,
        _request: Request<pb::control::GetAccessTokenRequest>,
    ) -> Result<Response<pb::control::GetAccessTokenResponse>, Status> {
        unimplemented("get_access_token")
    }

    async fn report_usage(
        &self,
        _request: Request<pb::control::ReportUsageRequest>,
    ) -> Result<Response<pb::control::ReportUsageResponse>, Status> {
        unimplemented("report_usage")
    }

    async fn get_usage(
        &self,
        _request: Request<pb::control::GetUsageRequest>,
    ) -> Result<Response<pb::control::GetUsageResponse>, Status> {
        unimplemented("get_usage")
    }

    async fn subscribe(
        &self,
        _request: Request<pb::control::SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        unimplemented("subscribe")
    }
}
