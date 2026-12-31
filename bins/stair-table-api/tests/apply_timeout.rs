// SPDX-License-Identifier: Apache-2.0
//! The org call deadline over a real tonic server: a deadline that expires answers 504
//! `timeout`, also for a second apply that waits on the org lock (A3-D2).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use axum::http::Request;
use stair_control::pb::org::stair_org_client::StairOrgClient;
use stair_control::pb::org::stair_org_server::{StairOrg, StairOrgServer};
use stair_control::pb::org::{
    ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, CreateOrgRequest, CreateOrgResponse,
    DestroyOrgRequest, DestroyOrgResponse, DropOrgRequest, DropOrgResponse, GetOrgDocumentRequest,
    GetOrgDocumentResponse, GetOrgStateRequest, GetOrgStateResponse, ListOrgsRequest,
    ListOrgsResponse, PlanOrgDocumentRequest, PlanOrgDocumentResponse, PurgeTableRequest,
    PurgeTableResponse, RetireTableRequest, RetireTableResponse,
};
use stair_table_api::org_config::{AdminToken, OrgApi, OrgConfigState, routes};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request as GrpcRequest, Response, Status};
use tower::ServiceExt;

const TOKEN: &str = "0123456789abcdef0123456789abcdef";

/// The controller's apply: one org lock, held while the apply runs.
struct Controller {
    lock: Mutex<()>,
    apply_takes: Duration,
}

#[tonic::async_trait]
impl StairOrg for Controller {
    async fn apply_org_document(
        &self,
        _: GrpcRequest<ApplyOrgDocumentRequest>,
    ) -> Result<Response<ApplyOrgDocumentResponse>, Status> {
        let _org_lock = self.lock.lock().await;
        tokio::time::sleep(self.apply_takes).await;
        Ok(Response::new(ApplyOrgDocumentResponse::default()))
    }
    async fn plan_org_document(
        &self,
        _: GrpcRequest<PlanOrgDocumentRequest>,
    ) -> Result<Response<PlanOrgDocumentResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_org_state(
        &self,
        _: GrpcRequest<GetOrgStateRequest>,
    ) -> Result<Response<GetOrgStateResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn list_orgs(
        &self,
        _: GrpcRequest<ListOrgsRequest>,
    ) -> Result<Response<ListOrgsResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn create_org(
        &self,
        _: GrpcRequest<CreateOrgRequest>,
    ) -> Result<Response<CreateOrgResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_org_document(
        &self,
        _: GrpcRequest<GetOrgDocumentRequest>,
    ) -> Result<Response<GetOrgDocumentResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn drop_org(
        &self,
        _: GrpcRequest<DropOrgRequest>,
    ) -> Result<Response<DropOrgResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn retire_table(
        &self,
        _: GrpcRequest<RetireTableRequest>,
    ) -> Result<Response<RetireTableResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn purge_table(
        &self,
        _: GrpcRequest<PurgeTableRequest>,
    ) -> Result<Response<PurgeTableResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn destroy_org(
        &self,
        _: GrpcRequest<DestroyOrgRequest>,
    ) -> Result<Response<DestroyOrgResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn set_org_app(
        &self,
        _: GrpcRequest<stair_control::pb::org::SetOrgAppRequest>,
    ) -> Result<Response<stair_control::pb::org::SetOrgAppResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn purge_output(
        &self,
        _: GrpcRequest<stair_control::pb::org::PurgeOutputRequest>,
    ) -> Result<Response<stair_control::pb::org::PurgeOutputResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn give_back(
        &self,
        _: GrpcRequest<stair_control::pb::org::GiveBackRequest>,
    ) -> Result<Response<stair_control::pb::org::GiveBackResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_database_login(
        &self,
        _: GrpcRequest<stair_control::pb::org::DatabaseLoginRequest>,
    ) -> Result<Response<stair_control::pb::org::DatabaseLoginResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn change_database_password(
        &self,
        _: GrpcRequest<stair_control::pb::org::DatabaseLoginRequest>,
    ) -> Result<Response<stair_control::pb::org::DatabaseLoginResponse>, Status> {
        Err(Status::unimplemented(""))
    }
}

/// The wire to the server above; only apply is used.
struct Wire(StairOrgClient<Channel>);

#[async_trait]
impl OrgApi for Wire {
    async fn apply(
        &self,
        r: GrpcRequest<ApplyOrgDocumentRequest>,
    ) -> Result<ApplyOrgDocumentResponse, Status> {
        Ok(self.0.clone().apply_org_document(r).await?.into_inner())
    }
    async fn get(
        &self,
        _: GrpcRequest<GetOrgDocumentRequest>,
    ) -> Result<GetOrgDocumentResponse, Status> {
        unreachable!()
    }
    async fn drop_org(&self, _: GrpcRequest<DropOrgRequest>) -> Result<DropOrgResponse, Status> {
        unreachable!()
    }
    async fn retire_table(
        &self,
        _: GrpcRequest<RetireTableRequest>,
    ) -> Result<RetireTableResponse, Status> {
        unreachable!()
    }
    async fn purge_table(
        &self,
        _: GrpcRequest<PurgeTableRequest>,
    ) -> Result<PurgeTableResponse, Status> {
        unreachable!()
    }
    async fn destroy_org(
        &self,
        _: GrpcRequest<DestroyOrgRequest>,
    ) -> Result<DestroyOrgResponse, Status> {
        unreachable!()
    }
    async fn plan(
        &self,
        _: GrpcRequest<PlanOrgDocumentRequest>,
    ) -> Result<PlanOrgDocumentResponse, Status> {
        unreachable!()
    }
    async fn state(
        &self,
        _: GrpcRequest<GetOrgStateRequest>,
    ) -> Result<GetOrgStateResponse, Status> {
        unreachable!()
    }
    async fn list_orgs(&self, _: GrpcRequest<ListOrgsRequest>) -> Result<ListOrgsResponse, Status> {
        unreachable!()
    }
    async fn create_org(
        &self,
        _: GrpcRequest<CreateOrgRequest>,
    ) -> Result<CreateOrgResponse, Status> {
        unreachable!()
    }
    async fn set_app(
        &self,
        _: GrpcRequest<stair_control::pb::org::SetOrgAppRequest>,
    ) -> Result<stair_control::pb::org::SetOrgAppResponse, Status> {
        unreachable!()
    }
    async fn purge_output(
        &self,
        _: GrpcRequest<stair_control::pb::org::PurgeOutputRequest>,
    ) -> Result<stair_control::pb::org::PurgeOutputResponse, Status> {
        unreachable!()
    }
    async fn give_back(
        &self,
        _: GrpcRequest<stair_control::pb::org::GiveBackRequest>,
    ) -> Result<stair_control::pb::org::GiveBackResponse, Status> {
        unreachable!()
    }
}

/// The REST router over a real tonic server whose apply takes `apply_takes`.
async fn app(apply_takes: Duration, apply_timeout: Duration) -> axum::Router {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let controller = Controller {
        lock: Mutex::new(()),
        apply_takes,
    };
    tokio::spawn(
        Server::builder()
            .add_service(StairOrgServer::new(controller))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let channel = Endpoint::from_shared(url).unwrap().connect_lazy();
    routes(OrgConfigState {
        api: Arc::new(Wire(StairOrgClient::new(channel))),
        token: Some(AdminToken::new(TOKEN).unwrap()),
        max_body_bytes: 1024,
        apply_timeout,
        require_organization: false,
        keys: None,
    })
}

async fn put(router: axum::Router) -> (u16, String) {
    let request = Request::builder()
        .method("PUT")
        .uri("/v1/orgs/acme/config")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("stair-by", "tester")
        .header("if-none-match", "*")
        .body(Body::from("{}"))
        .unwrap();
    let response = router.oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

#[tokio::test]
async fn apply_timeout_expired_deadline_over_real_tonic_is_a_retryable_504() {
    let router = app(Duration::from_secs(3), Duration::from_secs(1)).await;
    let (status, body) = put(router).await;
    assert_eq!(status, 504, "{body}");
    assert!(body.contains("\"code\":\"timeout\""), "{body}");
    assert!(body.contains("\"retryable\":\"with_care\""), "{body}");
}

#[tokio::test]
async fn apply_timeout_second_apply_waits_on_the_lock_then_gets_the_same_504() {
    // Each apply holds the lock 1 s. The first ends at 1 s; the second starts at 1 s, so
    // it would end at 2 s, after its own 1.5 s deadline.
    let router = app(Duration::from_secs(1), Duration::from_millis(1500)).await;
    let (first, second) = tokio::join!(put(router.clone()), put(router));
    let mut statuses = [first.0, second.0];
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 504], "{first:?} {second:?}");
}
