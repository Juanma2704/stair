// SPDX-License-Identifier: Apache-2.0
//! [`FlightService`] for handshake, GetFlightInfo, and DoGet.

use std::pin::Pin;
use std::sync::Arc;

use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::{Any, CommandStatementQuery};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaAsIpc, SchemaResult, Ticket,
};
use futures::{Stream, StreamExt, TryStreamExt};
use prost::Message;
use stair_batch::{QueryEngine, QueryErrorKind};
use stair_metrics::Timer;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};

use crate::authz::Authorizer;
use crate::error::{RpcError, flight_error};
use crate::header::parse_org;
use crate::keep_alive::{KeepAlive, parse_grpc_timeout};
use crate::metrics::{self, Rpc, Watched};
use crate::ticket::QueryTicket;

/// Arrow Flight service in front of [`QueryEngine`]. Two handles, no session.
pub struct StairFlightService {
    engine: Arc<dyn QueryEngine>,
    authorizer: Arc<dyn Authorizer>,
}

impl StairFlightService {
    /// Ready for a later `add_service`.
    pub fn new(
        engine: Arc<dyn QueryEngine>,
        authorizer: Arc<dyn Authorizer>,
    ) -> FlightServiceServer<Self> {
        FlightServiceServer::new(Self::from_handles(engine, authorizer))
    }

    pub(crate) fn from_handles(
        engine: Arc<dyn QueryEngine>,
        authorizer: Arc<dyn Authorizer>,
    ) -> Self {
        Self { engine, authorizer }
    }
}

type BoxedStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

fn stub(rpc: &'static str) -> Status {
    RpcError::StubbedRpc.into_status(rpc, None)
}

fn credential(metadata: &MetadataMap) -> Option<&str> {
    metadata.get("authorization").and_then(|v| v.to_str().ok())
}

fn statement_sql(descriptor: &FlightDescriptor) -> Result<String, RpcError> {
    if descriptor.r#type() != DescriptorType::Cmd {
        return Err(RpcError::NonCmdDescriptor);
    }
    let any = Any::decode(descriptor.cmd.as_ref()).map_err(|_| RpcError::UnsupportedCommand)?;
    match any.unpack::<CommandStatementQuery>() {
        Ok(Some(cmd)) => Ok(cmd.query),
        _ => Err(RpcError::UnsupportedCommand),
    }
}

/// The one table label of a path descriptor.
fn path_label(descriptor: &FlightDescriptor) -> Result<&str, Status> {
    match descriptor.path.as_slice() {
        [label] => Ok(label),
        _ => Err(Status::invalid_argument(
            "a path descriptor names exactly one table",
        )),
    }
}

fn status_from_flight(err: FlightError) -> Status {
    Status::from(err)
}

#[tonic::async_trait]
impl FlightService for StairFlightService {
    type HandshakeStream = BoxedStream<HandshakeResponse>;
    type ListFlightsStream = BoxedStream<FlightInfo>;
    type DoGetStream = BoxedStream<FlightData>;
    type DoPutStream = BoxedStream<PutResult>;
    type DoExchangeStream = BoxedStream<FlightData>;
    type DoActionStream = BoxedStream<arrow_flight::Result>;
    type ListActionsStream = BoxedStream<ActionType>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        let response = HandshakeResponse {
            protocol_version: 0,
            payload: Default::default(),
        };
        Ok(Response::new(Box::pin(futures::stream::once(async {
            Ok(response)
        }))))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(stub("list_flights"))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let timer = Timer::start();
        let answer = self.flight_info(request).await;
        metrics::answered(Rpc::GetFlightInfo, timer, &answer);
        answer
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(stub("poll_flight_info"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let timer = Timer::start();
        let answer = self.schema(request).await;
        metrics::answered(Rpc::GetSchema, timer, &answer);
        answer
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let timer = Timer::start();
        let answer = self.get(request, timer).await;
        metrics::answered(Rpc::DoGet, timer, &answer);
        answer
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(stub("do_put"))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(stub("do_exchange"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(stub("do_action"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(stub("list_actions"))
    }
}

impl StairFlightService {
    async fn flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let credential = credential(request.metadata()).map(str::to_owned);
        let org =
            parse_org(request.metadata()).map_err(|e| e.into_status("get_flight_info", None))?;
        let descriptor = request.into_inner();
        let sql =
            statement_sql(&descriptor).map_err(|e| e.into_status("get_flight_info", Some(&org)))?;
        self.authorizer
            .authorize(&org, credential.as_deref())
            .await
            .map_err(|e| RpcError::from(e).into_status("get_flight_info", Some(&org)))?;
        let schema = self
            .engine
            .schema_of(&org, &sql)
            .await
            .map_err(|e| RpcError::from(e).into_status("get_flight_info", Some(&org)))?;
        let ticket = QueryTicket { org, sql }.encode();
        let endpoint = FlightEndpoint::new().with_ticket(Ticket::new(ticket));
        let info = FlightInfo::new()
            .try_with_schema(schema.as_ref())
            .map_err(|_| RpcError::EncoderFault.into_status("get_flight_info", None))?
            .with_descriptor(descriptor)
            .with_endpoint(endpoint);
        Ok(Response::new(info))
    }

    /// The Arrow schema of one table label: a path descriptor `[label]`. The planned schema of
    /// `SELECT *` keeps each field's metadata, which is where a table's `radian.type` lives
    /// (P12.42 D-BI7). A table the engine cannot plan is `NOT_FOUND`: the statement is built
    /// here from the label alone, so planning fails only for an unknown table.
    async fn schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        if request.get_ref().r#type() != DescriptorType::Path {
            return Err(stub("get_schema"));
        }
        let credential = credential(request.metadata()).map(str::to_owned);
        let org = parse_org(request.metadata()).map_err(|e| e.into_status("get_schema", None))?;
        let descriptor = request.into_inner();
        let label = path_label(&descriptor)?;
        self.authorizer
            .authorize(&org, credential.as_deref())
            .await
            .map_err(|e| RpcError::from(e).into_status("get_schema", Some(&org)))?;
        let sql = format!("SELECT * FROM \"{}\"", label.replace('"', "\"\""));
        let schema = self.engine.schema_of(&org, &sql).await.map_err(|e| {
            if e.kind() == QueryErrorKind::InvalidArgument {
                return Status::not_found("unknown table");
            }
            RpcError::from(e).into_status("get_schema", Some(&org))
        })?;
        let result = SchemaAsIpc::new(schema.as_ref(), &IpcWriteOptions::default())
            .try_into()
            .map_err(|_| RpcError::EncoderFault.into_status("get_schema", None))?;
        Ok(Response::new(result))
    }

    async fn get(
        &self,
        request: Request<Ticket>,
        timer: Timer,
    ) -> Result<Response<BoxedStream<FlightData>>, Status> {
        let timeout =
            parse_grpc_timeout(request.metadata()).map_err(|e| e.into_status("do_get", None))?;
        let credential = credential(request.metadata()).map(str::to_owned);
        let ticket = QueryTicket::decode(&request.into_inner().ticket)
            .map_err(|e| e.into_status("do_get", None))?;
        let org = ticket.org.clone();
        self.authorizer
            .authorize(&org, credential.as_deref())
            .await
            .map_err(|e| RpcError::from(e).into_status("do_get", Some(&org)))?;
        let stream = self
            .engine
            .stream(&org, &ticket.sql)
            .await
            .map_err(|e| RpcError::from(e).into_status("do_get", Some(&org)))?;
        let schema = stream.schema();
        let batches = Watched::new(stream, timer).map(|item| item.map_err(flight_error));
        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batches)
            .map_err(status_from_flight);
        let kept = KeepAlive::wrap(encoded, timeout, Some(org));
        Ok(Response::new(Box::pin(kept)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    use arrow::array::{Array, ArrayRef, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use arrow_flight::sql::{CommandGetCatalogs, ProstMessageExt};
    use async_trait::async_trait;
    use datafusion::error::DataFusionError;
    use futures::TryStreamExt;
    use stair_batch::{MemQueryEngine, QueryError};
    use std::str::FromStr;
    use tonic::Code;
    use tonic::metadata::MetadataValue;

    use crate::authz::{AllowAll, AuthzError};
    use crate::header::ORG_HEADER;

    fn engine() -> Arc<MemQueryEngine> {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let array: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), (schema, vec![batch]));
        Arc::new(MemQueryEngine::new(orgs))
    }

    fn service(
        engine: Arc<dyn QueryEngine>,
        authorizer: Arc<dyn Authorizer>,
    ) -> StairFlightService {
        StairFlightService::from_handles(engine, authorizer)
    }

    fn with_org(mut request: Request<FlightDescriptor>, org: &str) -> Request<FlightDescriptor> {
        request
            .metadata_mut()
            .insert(ORG_HEADER, MetadataValue::from_str(org).expect("org"));
        request
    }

    fn statement(sql: &str) -> FlightDescriptor {
        let cmd = CommandStatementQuery {
            query: sql.to_owned(),
            transaction_id: None,
        };
        FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec())
    }

    fn empty_streaming<T: Send + 'static>() -> Streaming<T> {
        struct Nop<T>(std::marker::PhantomData<T>);
        impl<T: Send + 'static> tonic::codec::Decoder for Nop<T> {
            type Item = T;
            type Error = Status;
            fn decode(
                &mut self,
                _src: &mut tonic::codec::DecodeBuf<'_>,
            ) -> Result<Option<T>, Status> {
                Ok(None)
            }
        }
        Streaming::new_request(
            Nop(std::marker::PhantomData),
            tonic::body::Body::empty(),
            None,
            None,
        )
    }

    #[derive(Default)]
    struct CountingAuthz {
        orgs: Mutex<Vec<String>>,
        fail: Mutex<Option<AuthzError>>,
    }

    #[async_trait]
    impl Authorizer for CountingAuthz {
        async fn authorize(&self, org: &str, _credential: Option<&str>) -> Result<(), AuthzError> {
            self.orgs.lock().expect("orgs").push(org.to_owned());
            match self.fail.lock().expect("fail").take() {
                Some(err) => Err(err),
                None => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn f1_flight_info_envelope() {
        let eng = engine();
        let svc = service(Arc::clone(&eng) as Arc<dyn QueryEngine>, Arc::new(AllowAll));
        let descriptor = statement("SELECT n FROM t");
        let info = svc
            .get_flight_info(with_org(Request::new(descriptor.clone()), "acme"))
            .await
            .expect("info")
            .into_inner();

        let schema = info.clone().try_decode_schema().expect("schema");
        let expected = eng
            .schema_of("acme", "SELECT n FROM t")
            .await
            .expect("engine schema");
        assert_eq!(&schema, expected.as_ref());
        assert_eq!(info.flight_descriptor.as_ref(), Some(&descriptor));
        assert_eq!(info.endpoint.len(), 1);
        assert!(info.endpoint[0].location.is_empty());
        assert!(info.app_metadata.is_empty());
        assert_eq!(info.total_records, -1);
        assert_eq!(info.total_bytes, -1);
        let ticket = QueryTicket::decode(&info.endpoint[0].ticket.as_ref().expect("ticket").ticket)
            .expect("decode");
        assert_eq!(ticket.org, "acme");
        assert_eq!(ticket.sql, "SELECT n FROM t");
    }

    #[tokio::test]
    async fn f4_unknown_org_is_not_found() {
        let svc = service(engine(), Arc::new(AllowAll));
        let before = metrics::calls(Rpc::GetFlightInfo, Code::NotFound);
        let status = svc
            .get_flight_info(with_org(Request::new(statement("SELECT 1")), "missing"))
            .await
            .expect_err("unknown org");
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(
            metrics::calls(Rpc::GetFlightInfo, Code::NotFound),
            before + 1
        );
    }

    #[tokio::test]
    async fn f5_ddl_and_bad_sql_are_invalid_argument() {
        let eng = engine();
        eng.fail_next(QueryError::Plan(DataFusionError::NotImplemented(
            "CREATE TABLE is not supported".into(),
        )));
        let svc = service(Arc::clone(&eng) as Arc<dyn QueryEngine>, Arc::new(AllowAll));
        let ddl = svc
            .get_flight_info(with_org(
                Request::new(statement("CREATE TABLE t (x INT)")),
                "acme",
            ))
            .await
            .expect_err("ddl");
        assert_eq!(ddl.code(), Code::InvalidArgument);
        assert!(ddl.message().contains("not supported"), "{}", ddl.message());

        eng.fail_next(QueryError::Plan(DataFusionError::Plan(
            "column nope does not exist".into(),
        )));
        let bad = svc
            .get_flight_info(with_org(Request::new(statement("SELECT nope")), "acme"))
            .await
            .expect_err("bad sql");
        assert_eq!(bad.code(), Code::InvalidArgument);
        assert!(bad.message().contains("nope"), "{}", bad.message());
    }

    #[tokio::test]
    async fn f6_path_unknown_and_non_statement_are_unimplemented() {
        let svc = service(engine(), Arc::new(AllowAll));

        let path = svc
            .get_flight_info(with_org(
                Request::new(FlightDescriptor::new_path(vec!["t".into()])),
                "acme",
            ))
            .await
            .expect_err("path");
        assert_eq!(path.code(), Code::Unimplemented);

        let unknown = svc
            .get_flight_info(with_org(Request::new(FlightDescriptor::default()), "acme"))
            .await
            .expect_err("unknown");
        assert_eq!(unknown.code(), Code::Unimplemented);

        let other = CommandGetCatalogs {};
        let cmd = svc
            .get_flight_info(with_org(
                Request::new(FlightDescriptor::new_cmd(other.as_any().encode_to_vec())),
                "acme",
            ))
            .await
            .expect_err("non-statement");
        assert_eq!(cmd.code(), Code::Unimplemented);
    }

    fn unimplemented<T>(result: Result<T, Status>) -> Code {
        match result {
            Err(status) => status.code(),
            Ok(_) => panic!("expected unimplemented"),
        }
    }

    #[tokio::test]
    async fn f7_seven_stubs_are_unimplemented() {
        let svc = service(engine(), Arc::new(AllowAll));
        let descriptor = statement("SELECT 1");
        let codes = [
            unimplemented(svc.get_schema(Request::new(descriptor.clone())).await),
            unimplemented(svc.list_flights(Request::new(Criteria::default())).await),
            unimplemented(svc.poll_flight_info(Request::new(descriptor)).await),
            unimplemented(svc.list_actions(Request::new(Empty {})).await),
            unimplemented(svc.do_action(Request::new(Action::default())).await),
            unimplemented(svc.do_put(Request::new(empty_streaming())).await),
            unimplemented(svc.do_exchange(Request::new(empty_streaming())).await),
        ];
        for code in codes {
            assert_eq!(code, Code::Unimplemented);
        }
    }

    fn typed_engine() -> Arc<MemQueryEngine> {
        let typed = |name: &str, ty: &str| {
            Field::new(name, DataType::Int32, true)
                .with_metadata([("radian.type".to_owned(), ty.to_owned())].into())
        };
        let schema = Arc::new(Schema::new(vec![typed("a", "varchar"), typed("b", "text")]));
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), (schema, vec![]));
        Arc::new(MemQueryEngine::new(orgs))
    }

    fn path(labels: &[&str]) -> FlightDescriptor {
        FlightDescriptor::new_path(labels.iter().map(|l| (*l).to_owned()).collect())
    }

    #[tokio::test]
    async fn bo_get_schema_keeps_the_type_metadata() {
        let svc = service(typed_engine(), Arc::new(AllowAll));

        let result = svc
            .get_schema(with_org(Request::new(path(&["orders"])), "acme"))
            .await
            .expect("schema")
            .into_inner();

        let schema = Schema::try_from(&result).expect("decodes");
        let types: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| f.metadata().get("radian.type").cloned())
            .collect();
        assert_eq!(types, [Some("varchar".to_owned()), Some("text".to_owned())]);
    }

    #[tokio::test]
    async fn bo_get_schema_unknown_table_and_bad_path_are_refused() {
        let eng = typed_engine();
        let svc = service(Arc::clone(&eng) as Arc<dyn QueryEngine>, Arc::new(AllowAll));
        eng.fail_next(QueryError::Plan(DataFusionError::Plan(
            "table 'orders' not found".into(),
        )));
        let unknown = svc
            .get_schema(with_org(Request::new(path(&["orders"])), "acme"))
            .await
            .expect_err("unknown table");
        eng.fail_next(QueryError::Scan(stair_batch::ScanError::Bridge {
            class: stair_batch::ErrorClass::Transient,
            detail: "catalog down".into(),
        }));
        let down = svc
            .get_schema(with_org(Request::new(path(&["orders"])), "acme"))
            .await
            .expect_err("engine down");
        let two = svc
            .get_schema(with_org(Request::new(path(&["a", "b"])), "acme"))
            .await
            .expect_err("two names");

        assert_eq!(unknown.code(), Code::NotFound);
        assert_eq!(down.code(), Code::Unavailable);
        assert_eq!(two.code(), Code::InvalidArgument);
    }

    #[tokio::test]
    async fn bo_get_schema_foreign_org_is_refused_before_the_engine() {
        let authz = Arc::new(CountingAuthz {
            fail: Mutex::new(Some(AuthzError::PermissionDenied)),
            ..CountingAuthz::default()
        });
        let eng = typed_engine();
        eng.fail_next(QueryError::Internal {
            detail: "the engine must not be asked".into(),
        });
        let svc = service(Arc::clone(&eng) as Arc<dyn QueryEngine>, authz.clone());

        let refused = svc
            .get_schema(with_org(Request::new(path(&["orders"])), "other"))
            .await
            .expect_err("denied");

        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(*authz.orgs.lock().expect("orgs"), vec!["other"]);
        // The armed failure is still queued: the engine never ran.
        let still = svc
            .get_schema(with_org(Request::new(path(&["orders"])), "acme"))
            .await
            .expect_err("queued failure");
        assert_eq!(still.code(), Code::Internal);
    }

    /// Remembers the statement `schema_of` was asked to plan.
    #[derive(Default)]
    struct Recording(Mutex<Vec<String>>);

    #[async_trait]
    impl QueryEngine for Recording {
        async fn schema_of(
            &self,
            _org: &str,
            sql: &str,
        ) -> Result<arrow::datatypes::SchemaRef, QueryError> {
            self.0.lock().expect("sql").push(sql.to_owned());
            Ok(Arc::new(Schema::empty()))
        }

        async fn stream(
            &self,
            _org: &str,
            _sql: &str,
        ) -> Result<stair_batch::QueryStream, QueryError> {
            Err(QueryError::Internal {
                detail: "not used".into(),
            })
        }
    }

    #[tokio::test]
    async fn bo_get_schema_a_hostile_label_stays_one_quoted_identifier() {
        let recording = Arc::new(Recording::default());
        let svc = service(
            Arc::clone(&recording) as Arc<dyn QueryEngine>,
            Arc::new(AllowAll),
        );

        for label in ["orders", "a\" ; DROP TABLE x --", "\"\""] {
            svc.get_schema(with_org(Request::new(path(&[label])), "acme"))
                .await
                .expect("schema");
        }

        assert_eq!(
            *recording.0.lock().expect("sql"),
            [
                "SELECT * FROM \"orders\"",
                "SELECT * FROM \"a\"\" ; DROP TABLE x --\"",
                "SELECT * FROM \"\"\"\"\"\"",
            ]
        );
    }

    #[tokio::test]
    async fn f9_do_get_uses_ticket_org_not_header() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let acme_array: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let other_array: ArrayRef = Arc::new(Int32Array::from(vec![9]));
        let acme_batch = RecordBatch::try_new(Arc::clone(&schema), vec![acme_array]).expect("acme");
        let other_batch =
            RecordBatch::try_new(Arc::clone(&schema), vec![other_array]).expect("other");
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), (Arc::clone(&schema), vec![acme_batch]));
        orgs.insert("other".to_owned(), (schema, vec![other_batch]));
        let eng = Arc::new(MemQueryEngine::new(orgs));
        let svc = service(Arc::clone(&eng) as Arc<dyn QueryEngine>, Arc::new(AllowAll));

        let info = svc
            .get_flight_info(with_org(Request::new(statement("SELECT n FROM t")), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let mut request = Request::new(ticket);
        request
            .metadata_mut()
            .insert(ORG_HEADER, MetadataValue::from_static("other"));
        let stream = svc.do_get(request).await.expect("do_get").into_inner();
        let frames: Vec<FlightData> = stream.try_collect().await.expect("frames");
        assert!(
            !frames.is_empty(),
            "ticket org acme must stream; swapped header must not 404"
        );
    }

    #[tokio::test]
    async fn f11_authorizer_runs_twice_with_ticket_org_and_maps_codes() {
        let authz = Arc::new(CountingAuthz::default());
        let svc = service(engine(), Arc::clone(&authz) as Arc<dyn Authorizer>);
        let info = svc
            .get_flight_info(with_org(Request::new(statement("SELECT n FROM t")), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let mut request = Request::new(ticket);
        request
            .metadata_mut()
            .insert(ORG_HEADER, MetadataValue::from_static("other"));
        svc.do_get(request).await.expect("do_get");
        assert_eq!(*authz.orgs.lock().expect("orgs"), vec!["acme", "acme"]);

        for (err, code) in [
            (AuthzError::Unauthenticated, Code::Unauthenticated),
            (AuthzError::PermissionDenied, Code::PermissionDenied),
            (
                AuthzError::Unavailable {
                    detail: "down".into(),
                },
                Code::Unavailable,
            ),
        ] {
            let deny = Arc::new(CountingAuthz {
                fail: Mutex::new(Some(err)),
                ..CountingAuthz::default()
            });
            let svc = service(engine(), deny as Arc<dyn Authorizer>);
            let status = svc
                .get_flight_info(with_org(Request::new(statement("SELECT 1")), "acme"))
                .await
                .expect_err("denied");
            assert_eq!(status.code(), code);
        }
    }

    #[tokio::test]
    async fn f17_handshake_skips_authz_and_adds_no_metadata() {
        let authz = Arc::new(CountingAuthz::default());
        let svc = service(engine(), Arc::clone(&authz) as Arc<dyn Authorizer>);
        let response = svc
            .handshake(Request::new(empty_streaming()))
            .await
            .expect("handshake");
        assert!(response.metadata().is_empty());
        let messages: Vec<HandshakeResponse> = response
            .into_inner()
            .try_collect()
            .await
            .expect("responses");
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].protocol_version, 0);
        assert!(messages[0].payload.is_empty());
        assert!(authz.orgs.lock().expect("orgs").is_empty());
    }

    #[tokio::test]
    async fn f15_malformed_grpc_timeout_is_invalid_argument() {
        let svc = service(engine(), Arc::new(AllowAll));
        let info = svc
            .get_flight_info(with_org(Request::new(statement("SELECT n FROM t")), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let mut request = Request::new(ticket);
        request
            .metadata_mut()
            .insert("grpc-timeout", MetadataValue::from_static("nope"));
        let status = match svc.do_get(request).await {
            Err(status) => status,
            Ok(_) => panic!("malformed"),
        };
        assert_eq!(status.code(), Code::InvalidArgument);
    }

    async fn connect(
        server: FlightServiceServer<StairFlightService>,
    ) -> arrow_flight::flight_service_client::FlightServiceClient<tonic::transport::Channel> {
        let (client_io, server_io) = tokio::io::duplex(1024 * 1024);
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(server)
                .serve_with_incoming(tokio_stream::once(Ok::<_, std::io::Error>(server_io)))
                .await;
        });
        let mut client_io = Some(client_io);
        let connector = tower::service_fn(move |_: tonic::transport::Uri| {
            let io = client_io.take();
            async move {
                io.map(hyper_util::rt::TokioIo::new)
                    .ok_or_else(|| std::io::Error::other("duplex connector already used"))
            }
        });
        let channel = tonic::transport::Endpoint::from_static("http://duplex")
            .connect_with_connector(connector)
            .await
            .expect("dial");
        arrow_flight::flight_service_client::FlightServiceClient::new(channel)
    }

    async fn decode_batches(stream: tonic::Streaming<FlightData>) -> Vec<RecordBatch> {
        use arrow_flight::decode::FlightRecordBatchStream;
        use futures::StreamExt;
        FlightRecordBatchStream::new_from_flight_data(stream.map(|item| item.map_err(Into::into)))
            .try_collect()
            .await
            .expect("decode")
    }

    #[tokio::test]
    async fn f2_get_flight_info_then_do_get_over_duplex() {
        let mut client = connect(StairFlightService::new(engine(), Arc::new(AllowAll))).await;
        let info = client
            .get_flight_info(with_org(Request::new(statement("SELECT n FROM t")), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let stream = client
            .do_get(Request::new(ticket))
            .await
            .expect("do_get")
            .into_inner();
        let batches = decode_batches(stream).await;
        let rows: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("i32")
                    .iter()
                    .map(|v| v.expect("non-null"))
            })
            .collect();
        assert_eq!(rows, vec![1, 2]);
    }

    #[tokio::test]
    async fn f3_zero_row_result_still_sends_schema() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), (Arc::clone(&schema), vec![]));
        let eng = Arc::new(MemQueryEngine::new(orgs));
        let mut client = connect(StairFlightService::new(
            eng as Arc<dyn QueryEngine>,
            Arc::new(AllowAll),
        ))
        .await;
        let info = client
            .get_flight_info(with_org(Request::new(statement("SELECT n FROM t")), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let stream = client
            .do_get(Request::new(ticket))
            .await
            .expect("do_get")
            .into_inner();
        use arrow_flight::decode::FlightRecordBatchStream;
        use futures::StreamExt;
        let mut decoded = FlightRecordBatchStream::new_from_flight_data(
            stream.map(|item| item.map_err(Into::into)),
        );
        let mut batches = Vec::new();
        while let Some(item) = decoded.next().await {
            batches.push(item.expect("batch"));
        }
        assert!(
            batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0),
            "zero-row result"
        );
        assert_eq!(
            decoded.schema().map(|s| s.as_ref()),
            Some(schema.as_ref()),
            "zero-row result still carries a schema"
        );
    }

    struct MapCatalog {
        orgs: BTreeMap<String, stair_batch::OrgSchemas>,
    }

    impl stair_batch::OrgCatalog for MapCatalog {
        fn schemas(
            &self,
            org: &str,
        ) -> Result<Option<stair_batch::OrgSchemas>, stair_batch::QueryError> {
            Ok(self.orgs.get(org).cloned())
        }
    }

    #[derive(Debug)]
    struct HangStream {
        schema: arrow::datatypes::SchemaRef,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for HangStream {
        fn drop(&mut self) {
            self.dropped
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl futures::Stream for HangStream {
        type Item = datafusion::common::Result<RecordBatch>;
        fn poll_next(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Pending
        }
    }

    impl datafusion::physical_plan::RecordBatchStream for HangStream {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[derive(Debug)]
    struct HangExec {
        cache: Arc<datafusion::physical_plan::PlanProperties>,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    impl HangExec {
        fn new(
            schema: arrow::datatypes::SchemaRef,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        ) -> Self {
            use datafusion::physical_expr::EquivalenceProperties;
            use datafusion::physical_plan::Partitioning;
            use datafusion::physical_plan::execution_plan::{
                Boundedness, EmissionType, SchedulingType,
            };
            let cache = datafusion::physical_plan::PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative);
            Self {
                cache: Arc::new(cache),
                dropped,
            }
        }
    }

    impl datafusion::physical_plan::DisplayAs for HangExec {
        fn fmt_as(
            &self,
            _t: datafusion::physical_plan::DisplayFormatType,
            f: &mut std::fmt::Formatter,
        ) -> std::fmt::Result {
            write!(f, "HangExec")
        }
    }

    impl datafusion::physical_plan::ExecutionPlan for HangExec {
        fn name(&self) -> &'static str {
            "HangExec"
        }

        fn properties(&self) -> &Arc<datafusion::physical_plan::PlanProperties> {
            &self.cache
        }

        fn children(&self) -> Vec<&Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            vec![]
        }

        fn with_new_children(
            self: Arc<Self>,
            _: Vec<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
        ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<datafusion::execution::TaskContext>,
        ) -> datafusion::common::Result<datafusion::physical_plan::SendableRecordBatchStream>
        {
            Ok(Box::pin(HangStream {
                schema: datafusion::physical_plan::ExecutionPlan::schema(self),
                dropped: Arc::clone(&self.dropped),
            }))
        }
    }

    #[derive(Debug)]
    struct HangTable {
        schema: arrow::datatypes::SchemaRef,
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl datafusion::catalog::TableProvider for HangTable {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            Arc::clone(&self.schema)
        }

        fn table_type(&self) -> datafusion::logical_expr::TableType {
            datafusion::logical_expr::TableType::Base
        }

        async fn scan(
            &self,
            _state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[datafusion::logical_expr::Expr],
            _limit: Option<usize>,
        ) -> datafusion::common::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            Ok(Arc::new(HangExec::new(
                Arc::clone(&self.schema),
                Arc::clone(&self.dropped),
            )))
        }
    }

    #[tokio::test]
    async fn f16_dropping_client_stream_drops_engine_stream() {
        use datafusion::catalog::SchemaProvider;
        use stair_batch::{AdHocEngine, BatchRuntime, OrgSchemas, StagingSchema};
        use std::num::NonZeroUsize;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let dropped = Arc::new(AtomicBool::new(false));
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
        let hang = Arc::new(HangTable {
            schema,
            dropped: Arc::clone(&dropped),
        });
        let staging = Arc::new(StagingSchema::new());
        staging
            .register_table("t".to_owned(), hang)
            .expect("register");
        let schemas = OrgSchemas::new().insert("staging", staging);
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), schemas);
        let engine = Arc::new(AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            MapCatalog { orgs },
            NonZeroUsize::new(1).expect("limit"),
        ));
        let mut client = connect(StairFlightService::new(engine, Arc::new(AllowAll))).await;
        let info = client
            .get_flight_info(with_org(
                Request::new(statement("SELECT n FROM staging.t")),
                "acme",
            ))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let stream = client.do_get(Request::new(ticket)).await.expect("do_get");
        drop(stream);
        let start = std::time::Instant::now();
        while !dropped.load(Ordering::SeqCst) {
            if start.elapsed() > Duration::from_secs(2) {
                panic!("engine stream was not dropped");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    #[tokio::test]
    async fn f18_mid_stream_order_by_is_resource_exhausted() {
        use arrow::array::Int64Array;
        use datafusion::catalog::{MemTable, SchemaProvider};
        use futures::StreamExt;
        use stair_batch::{AdHocEngine, BatchRuntime, OrgSchemas, StagingSchema};
        use std::num::NonZeroUsize;

        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let array: ArrayRef = Arc::new(Int64Array::from_iter_values(0..50_000));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        let table = Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("memtable"));
        let staging = Arc::new(StagingSchema::new());
        staging
            .register_table("t".to_owned(), table)
            .expect("register");
        let schemas = OrgSchemas::new().insert("staging", staging);
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), schemas);
        let engine = Arc::new(AdHocEngine::new(
            Arc::new(BatchRuntime::new(8 * 1024)),
            MapCatalog { orgs },
            NonZeroUsize::new(1).expect("limit"),
        ));
        let mut client = connect(StairFlightService::new(engine, Arc::new(AllowAll))).await;
        let info = client
            .get_flight_info(with_org(
                Request::new(statement("SELECT * FROM staging.t ORDER BY n DESC")),
                "acme",
            ))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        let mut stream = client
            .do_get(Request::new(ticket))
            .await
            .expect("do_get returned")
            .into_inner();
        let err = loop {
            match stream.next().await {
                Some(Ok(_)) => continue,
                Some(Err(status)) => break status,
                None => panic!("stream ended without error"),
            }
        };
        assert_eq!(err.code(), Code::ResourceExhausted, "{}", err.message());
        assert_ne!(err.code(), Code::Internal);
    }

    /// A schema whose `table` counts lookups, as the worker's Lake schema does when it asks the
    /// controller for the table and loads it from the catalog.
    #[derive(Debug)]
    struct CountingSchema {
        table: Arc<dyn datafusion::catalog::TableProvider>,
        lookups: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl datafusion::catalog::SchemaProvider for CountingSchema {
        fn table_names(&self) -> Vec<String> {
            vec!["t".to_owned()]
        }

        async fn table(
            &self,
            _name: &str,
        ) -> Result<Option<Arc<dyn datafusion::catalog::TableProvider>>, DataFusionError> {
            self.lookups
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Some(Arc::clone(&self.table)))
        }

        fn table_exist(&self, _name: &str) -> bool {
            true
        }
    }

    /// An `acme` engine over one table `lake.t` of three `Int64` rows, and its lookup counter.
    fn counting_engine() -> (Arc<dyn QueryEngine>, Arc<std::sync::atomic::AtomicUsize>) {
        use stair_batch::{AdHocEngine, BatchRuntime, OrgSchemas};
        use std::num::NonZeroUsize;

        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let array: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![array]).expect("batch");
        let table = Arc::new(
            datafusion::catalog::MemTable::try_new(schema, vec![vec![batch]]).expect("memtable"),
        );
        let lookups = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let lake = Arc::new(CountingSchema {
            table,
            lookups: Arc::clone(&lookups),
        });
        let mut orgs = BTreeMap::new();
        orgs.insert("acme".to_owned(), OrgSchemas::new().insert("lake", lake));
        let engine = Arc::new(AdHocEngine::new(
            Arc::new(BatchRuntime::new(64 * 1024 * 1024)),
            MapCatalog { orgs },
            NonZeroUsize::new(1).expect("limit"),
        ));
        (engine, lookups)
    }

    async fn planned_ticket(
        svc: &StairFlightService,
        sql: &str,
    ) -> (arrow::datatypes::Schema, Ticket) {
        let info = svc
            .get_flight_info(with_org(Request::new(statement(sql)), "acme"))
            .await
            .expect("info")
            .into_inner();
        let ticket = info.endpoint[0].ticket.clone().expect("ticket");
        (Schema::try_from(info).expect("schema"), ticket)
    }

    async fn streamed_schema(
        svc: &StairFlightService,
        ticket: Ticket,
    ) -> arrow::datatypes::SchemaRef {
        let stream = svc
            .do_get(Request::new(ticket))
            .await
            .expect("do_get")
            .into_inner();
        let batches: Vec<RecordBatch> =
            arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(
                stream.map(|item| item.map_err(Into::into)),
            )
            .try_collect()
            .await
            .expect("batches");
        batches[0].schema()
    }

    #[tokio::test]
    async fn plan_once_resolution_count() {
        let (engine, lookups) = counting_engine();
        let authz = Arc::new(CountingAuthz::default());
        let svc = service(engine, Arc::clone(&authz) as Arc<dyn Authorizer>);
        let plain = "SELECT n FROM lake.t";
        let wrapper = format!("SELECT * FROM ({plain}) AS q(c1)");

        planned_ticket(&svc, plain).await;
        let (_, ticket) = planned_ticket(&svc, &wrapper).await;
        streamed_schema(&svc, ticket).await;

        assert_eq!(
            authz.orgs.lock().expect("orgs").len(),
            3,
            "every call authorizes"
        );
        assert_eq!(
            lookups.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the stream reuses the wrapper's plan instead of resolving the table again"
        );
    }

    #[tokio::test]
    async fn plan_once_cache_do_get_without_a_planned_ticket_still_streams() {
        let (engine, lookups) = counting_engine();
        let svc = service(engine, Arc::new(AllowAll));
        let ticket = Ticket::new(
            QueryTicket {
                org: "acme".into(),
                sql: "SELECT n FROM lake.t".into(),
            }
            .encode(),
        );

        let schema = streamed_schema(&svc, ticket).await;

        assert_eq!(schema.field(0).name(), "n");
        assert_eq!(lookups.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn plan_once_names_and_types() {
        let plain = "SELECT n AS total, n + 1 AS next FROM lake.t";
        let wrapper = format!("SELECT * FROM ({plain}) AS q(c1, c2)");

        let (engine, _) = counting_engine();
        let warm = service(engine, Arc::new(AllowAll));
        let (plain_schema, _) = planned_ticket(&warm, plain).await;
        let (_, ticket) = planned_ticket(&warm, &wrapper).await;
        let reused = streamed_schema(&warm, ticket.clone()).await;

        let (engine, _) = counting_engine();
        let cold = service(engine, Arc::new(AllowAll));
        let planned_fresh = streamed_schema(&cold, ticket).await;

        let names = |schema: &Schema| -> Vec<String> {
            schema.fields().iter().map(|f| f.name().clone()).collect()
        };
        assert_eq!(
            names(&plain_schema),
            ["total", "next"],
            "aliases survive the plan"
        );
        assert_eq!(names(&reused), ["c1", "c2"]);
        assert_eq!(
            reused, planned_fresh,
            "names and types match a statement nobody planned first"
        );
        assert!(
            reused
                .fields()
                .iter()
                .all(|f| f.data_type() == &DataType::Int64)
        );
    }
}
