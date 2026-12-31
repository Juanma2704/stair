// SPDX-License-Identifier: Apache-2.0
//! The Flight client behind [`LakeEngine`] (D-IC14, PD5): one worker address, one query
//! token per org, asked of the controller. The worker authorizes the token for the org and resolves the label there,
//! so this module never names an Iceberg table. The address is asked again for each new
//! connection, and a new controller connection replaces the channel (P13.11 D8).

use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
use arrow_flight::{FlightData, FlightDescriptor};
use arrow_json::WriterBuilder;
use arrow_json::writer::JsonArray;
use async_trait::async_trait;
use futures::{Stream, StreamExt as _, TryStreamExt};
use prost::Message;
use stair_control::leader::followed;
use stair_control::{Credential, CredentialClient};
use stair_metrics::Timer;
use stair_table::{
    AnswerRoom, FrontQuery, LakeColumnInfo, LakeEngine, LakePage, LakeSelect, LakeStatement, OrgId,
    StatementColumn, StatementRows, TableError, TableName,
};
use tokio::sync::watch;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Status, Streaming};

/// Org metadata key the worker's Flight service reads on `GetFlightInfo`.
const ORG_HEADER: &str = "stair-org";

pub struct FlightLakeEngine {
    /// The channel, and the controller connections it has seen.
    lake: Mutex<(Channel, watch::Receiver<u64>)>,
    follow: Box<dyn Fn() -> Channel + Send + Sync>,
    credentials: CredentialClient,
    retry_after: Duration,
}

impl FlightLakeEngine {
    /// The channel connects on first use, to the address `find` answers. A tick of
    /// `connections` replaces it. `retry_after` is the hint of a transient refusal.
    pub fn new<F, Fut>(
        find: F,
        connections: watch::Receiver<u64>,
        credentials: CredentialClient,
        retry_after: Duration,
    ) -> Self
    where
        F: Fn() -> Fut + Clone + Send + Sync + 'static,
        Fut: Future<Output = Option<SocketAddr>> + Send + 'static,
    {
        let follow = Box::new(move || followed(find.clone()));
        Self {
            lake: Mutex::new((follow(), connections)),
            follow,
            credentials,
            retry_after,
        }
    }

    fn client(&self) -> FlightServiceClient<Channel> {
        // A poisoned lock only means another request panicked; the pair is whole.
        let mut lake = self.lake.lock().unwrap_or_else(PoisonError::into_inner);
        let (channel, connections) = &mut *lake;
        if connections.has_changed().unwrap_or(false) {
            connections.mark_unchanged();
            *channel = (self.follow)();
        }
        FlightServiceClient::new(channel.clone())
    }

    fn unavailable(&self) -> TableError {
        TableError::Unavailable {
            retry_after: self.retry_after,
        }
    }

    /// The org's query token, from the controller (P12.44 D10). A controller that does not answer
    /// is a transient refusal, not a missing table.
    async fn token(&self, org: &OrgId) -> Result<Credential, TableError> {
        self.credentials
            .query_token(org.as_str())
            .await
            .map_err(|error| {
                tracing::error!(%error, "the query token of an org was not served");
                self.unavailable()
            })
    }

    fn request<T>(
        &self,
        token: &Credential,
        org: &OrgId,
        message: T,
    ) -> Result<Request<T>, TableError> {
        let mut bearer = MetadataValue::try_from(format!("Bearer {}", token.expose()))
            .map_err(|_| self.unavailable())?;
        bearer.set_sensitive(true);
        let org_value = MetadataValue::try_from(org.as_str()).map_err(|_| TableError::NotFound)?;
        let mut request = Request::new(message);
        request.metadata_mut().insert("authorization", bearer);
        request.metadata_mut().insert(ORG_HEADER, org_value);
        Ok(request)
    }

    /// `PermissionDenied`, `Unauthenticated` and `NotFound` are one refusal, so a cross-org
    /// probe learns nothing. Anything else is transient.
    fn refusal(&self, status: &Status) -> TableError {
        match status.code() {
            Code::PermissionDenied | Code::Unauthenticated | Code::NotFound => TableError::NotFound,
            code => {
                tracing::warn!(?code, "the lake read engine refused a read");
                self.unavailable()
            }
        }
    }

    fn command(&self, text: &str) -> FlightDescriptor {
        let command = CommandStatementQuery {
            query: text.to_owned(),
            transaction_id: None,
        };
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec())
    }

    /// The schema the worker plans for `text`, without running it.
    async fn plan(&self, org: &OrgId, text: &str) -> Result<Schema, TableError> {
        let token = self.token(org).await?;
        let mut client = self.client();
        let info = client
            .get_flight_info(self.request(&token, org, self.command(text))?)
            .await
            .map_err(|status| self.refusal(&status))?
            .into_inner();
        info.try_decode_schema().map_err(|error| {
            tracing::error!(%error, "a statement schema did not decode");
            self.unavailable()
        })
    }

    /// The answer of `text` as the worker sends it.
    async fn send(&self, org: &OrgId, text: &str) -> Result<Streaming<FlightData>, TableError> {
        let token = self.token(org).await?;
        let mut client = self.client();
        let info = client
            .get_flight_info(self.request(&token, org, self.command(text))?)
            .await
            .map_err(|status| self.refusal(&status))?
            .into_inner();
        let ticket = info
            .endpoint
            .into_iter()
            .find_map(|endpoint| endpoint.ticket)
            .ok_or_else(|| self.unavailable())?;
        Ok(client
            .do_get(self.request(&token, org, ticket)?)
            .await
            .map_err(|status| self.refusal(&status))?
            .into_inner())
    }

    async fn run(&self, org: &OrgId, text: &str) -> Result<Vec<RecordBatch>, TableError> {
        let data = self.send(org, text).await?.map_err(FlightError::from);
        self.decoded(data).await
    }

    async fn decoded(
        &self,
        data: impl Stream<Item = Result<FlightData, FlightError>> + Send + 'static,
    ) -> Result<Vec<RecordBatch>, TableError> {
        FlightRecordBatchStream::new_from_flight_data(data)
            .try_collect()
            .await
            .map_err(|error| self.flight_refusal(error))
    }

    /// The worker's `get_schema` answer for one label. `None` is a label it does not know.
    async fn label_schema(
        &self,
        org: &OrgId,
        label: &TableName,
    ) -> Result<Option<Schema>, TableError> {
        let descriptor = FlightDescriptor::new_path(vec![label.as_str().to_owned()]);
        let token = self.token(org).await?;
        let mut client = self.client();
        let found = client
            .get_schema(self.request(&token, org, descriptor)?)
            .await;
        let result = match found {
            Ok(response) => response.into_inner(),
            Err(status) if status.code() == Code::NotFound => return Ok(None),
            Err(status) => return Err(self.refusal(&status)),
        };
        let schema = Schema::try_from(&result).map_err(|error| {
            tracing::error!(%error, "a lake schema did not decode");
            self.unavailable()
        })?;
        Ok(Some(schema))
    }

    fn flight_refusal(&self, error: FlightError) -> TableError {
        match error {
            FlightError::Tonic(status) => self.refusal(&status),
            other => {
                tracing::warn!(error = %other, "the lake read engine broke a read");
                self.unavailable()
            }
        }
    }
}

#[async_trait]
impl LakeEngine for FlightLakeEngine {
    async fn read(&self, org: &OrgId, sql: &LakeSelect) -> Result<LakePage, TableError> {
        let batches = self.run(org, sql.as_str()).await?;
        let timer = Timer::start();
        let rendered = rows_json(&batches);
        crate::metrics::lake_rendered(timer);
        rendered.map_err(|error| {
            tracing::error!(%error, "a lake read did not render as JSON");
            self.unavailable()
        })
    }

    /// Plans the plain statement for its column names and types (no run, no permit), then reads
    /// the stream of the aliased wrapper and rebuilds the rows by position (PD5).
    async fn query(&self, org: &OrgId, sql: &LakeStatement) -> Result<StatementRows, TableError> {
        let schema = self.plan(org, sql.schema_sql()).await?;
        let columns: Vec<StatementColumn> = schema
            .fields()
            .iter()
            .map(|field| StatementColumn {
                name: field.name().clone(),
                type_name: field.data_type().to_string(),
            })
            .collect();
        let batches = self.run(org, &sql.data_sql(columns.len())).await?;
        let timer = Timer::start();
        let rendered = positional_rows(&batches);
        crate::metrics::lake_rendered(timer);
        let rows = rendered.map_err(|error| {
            tracing::error!(%error, "a statement result did not render as JSON");
            self.unavailable()
        })?;
        Ok(StatementRows { columns, rows })
    }

    async fn batches(
        &self,
        org: &OrgId,
        sql: &FrontQuery,
        room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, TableError> {
        let data = self.send(org, sql.sql()).await?.map_err(FlightError::from);
        self.decoded(counted(data, room.clone())).await
    }

    async fn describe(
        &self,
        org: &OrgId,
        label: &TableName,
    ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
        Ok(self
            .label_schema(org, label)
            .await?
            .map(|schema| columns_of(&schema)))
    }

    async fn mirror_position(
        &self,
        org: &OrgId,
        label: &TableName,
    ) -> Result<Option<String>, TableError> {
        Ok(self
            .label_schema(org, label)
            .await?
            .and_then(|schema| schema.metadata().get(SOURCE_METADATA).cloned()))
    }
}

/// `data` for as long as `room` takes what arrives (P13.13 D8). The first message above it ends
/// the read, so the worker's query is dropped.
fn counted(
    data: impl Stream<Item = Result<FlightData, FlightError>> + Send + 'static,
    room: AnswerRoom,
) -> impl Stream<Item = Result<FlightData, FlightError>> + Send + 'static {
    data.map(move |message| {
        let mut message = message?;
        if !room.take(message.data_header.len() + message.data_body.len()) {
            return Err(FlightError::ExternalError("the answer is too large".into()));
        }
        // The arrays keep the body, so it gets memory of its own: a slice of the connection's
        // read buffer can keep more than was counted.
        message.data_body = message.data_body.to_vec().into();
        Ok(message)
    })
}

/// The schema metadata key of a mirror's source position, `lsn.class.ordinal` (P12.43 D-ST3).
const SOURCE_METADATA: &str = "radian.cdc.source";

/// The column type the worker names in each field's metadata (P12.42 D-BI7).
const TYPE_METADATA: &str = "radian.type";

/// The columns of a `get_schema` answer. A field with no type name is not a Stair column.
fn columns_of(schema: &Schema) -> Vec<LakeColumnInfo> {
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            Some(LakeColumnInfo {
                name: field.name().clone(),
                data_type: field.metadata().get(TYPE_METADATA)?.clone(),
            })
        })
        .collect()
}

/// Rows as cell arrays. The wrapper names its columns `c1..cn`, so each cell is read by that
/// name and duplicate output names cannot collide.
fn positional_rows(
    batches: &[RecordBatch],
) -> Result<Vec<Vec<serde_json::Value>>, Box<dyn std::error::Error>> {
    let page = rows_json(batches)?;
    let serde_json::Value::Array(objects) = serde_json::from_str(&page.body)? else {
        return Err("a statement result is not an array".into());
    };
    let width = batches.first().map_or(0, |batch| batch.num_columns());
    objects
        .into_iter()
        .map(|object| {
            (1..=width)
                .map(|i| {
                    object
                        .get(format!("c{i}"))
                        .cloned()
                        .ok_or_else(|| format!("column c{i} is missing").into())
                })
                .collect()
        })
        .collect()
}

/// The REST row array: explicit nulls, one object per row.
fn rows_json(batches: &[RecordBatch]) -> Result<LakePage, arrow::error::ArrowError> {
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(true)
        // Postgres spells a UTC offset `+00:00`, not `Z`.
        .with_timestamp_tz_format("%Y-%m-%dT%H:%M:%S%.f%:z".to_owned())
        .build::<_, JsonArray>(Vec::new());
    let refs: Vec<&RecordBatch> = batches.iter().collect();
    writer.write_batches(&refs)?;
    writer.finish()?;
    let body = String::from_utf8(writer.into_inner())
        .map_err(|error| arrow::error::ArrowError::JsonError(error.to_string()))?;
    let rows = batches.iter().map(|batch| batch.num_rows() as u64).sum();
    Ok(LakePage {
        rows,
        body: if body.is_empty() {
            "[]".to_owned()
        } else {
            body
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use stair_table::AnswerMemory;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::net::TcpListener;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::service::Routes;
    use tonic::transport::Server;

    use crate::tokens::fake::FakeControl;

    fn engine(credentials: CredentialClient) -> FlightLakeEngine {
        FlightLakeEngine::new(
            || std::future::ready(Some(SocketAddr::from(([127, 0, 0, 1], 1)))),
            watch::Sender::new(0).subscribe(),
            credentials,
            Duration::from_secs(3),
        )
    }

    /// A worker that serves no route, and how many connections it took.
    async fn worker() -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let taken = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&taken);
        let incoming = futures::StreamExt::inspect(TcpListenerStream::new(listener), move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        });
        tokio::spawn(
            Server::builder()
                .add_routes(Routes::default())
                .serve_with_incoming(incoming),
        );
        (address, taken)
    }

    /// V31: the channel goes to the address the controller names at each new connection.
    #[tokio::test]
    async fn p1311_a_new_controller_connection_asks_the_lake_address_again() {
        let ((first, on_first), (second, on_second)) = (worker().await, worker().await);
        let address = Arc::new(Mutex::new(first));
        let asked = Arc::clone(&address);
        let connections = watch::Sender::new(0);
        let engine = FlightLakeEngine::new(
            move || std::future::ready(Some(*asked.lock().expect("address"))),
            connections.subscribe(),
            FakeControl::default().client().await,
            Duration::from_secs(3),
        );
        let org = OrgId::new("acme");
        let read = || engine.plan(&org, "SELECT 1");

        read().await.expect_err("no route");
        *address.lock().expect("address") = second;
        read().await.expect_err("no route");
        assert_eq!(on_second.load(Ordering::SeqCst), 0, "the connection holds");

        connections.send_replace(1);
        read().await.expect_err("no route");
        read().await.expect_err("no route");

        assert_eq!(on_first.load(Ordering::SeqCst), 1);
        assert_eq!(on_second.load(Ordering::SeqCst), 1);
    }

    /// A controller that is not there: its channel refuses every connection.
    fn dead_controller() -> CredentialClient {
        let channel = Channel::from_static("http://127.0.0.1:1").connect_lazy();
        CredentialClient::new(channel, Credential::new("boot".to_owned()))
    }

    #[test]
    fn bo_describe_columns_come_from_type_metadata() {
        let typed = |name: &str, ty: &str| {
            Field::new(name, DataType::Utf8, true)
                .with_metadata([(TYPE_METADATA.to_owned(), ty.to_owned())].into())
        };
        let schema = Schema::new(vec![
            typed("a", "varchar"),
            typed("b", "text"),
            Field::new("untyped", DataType::Utf8, true),
        ]);

        let found: Vec<_> = columns_of(&schema)
            .into_iter()
            .map(|c| (c.name, c.data_type))
            .collect();

        assert_eq!(
            found,
            [("a".into(), "varchar".into()), ("b".into(), "text".into())]
        );
    }

    #[tokio::test]
    async fn lake_engine_unavailable_is_transient_and_the_three_denials_are_one_refusal() {
        let engine = engine(dead_controller());

        for code in [
            Code::PermissionDenied,
            Code::Unauthenticated,
            Code::NotFound,
        ] {
            assert_eq!(
                engine.refusal(&Status::new(code, "other org")),
                TableError::NotFound
            );
        }
        for code in [Code::Unavailable, Code::Internal, Code::ResourceExhausted] {
            assert_eq!(
                engine.refusal(&Status::new(code, "down")),
                TableError::Unavailable {
                    retry_after: Duration::from_secs(3)
                }
            );
        }
    }

    #[tokio::test]
    async fn lake_engine_without_a_controller_is_transient_not_a_missing_table() {
        let engine = engine(dead_controller());

        let error = engine
            .token(&OrgId::new("acme"))
            .await
            .expect_err("no controller");

        assert_eq!(
            error,
            TableError::Unavailable {
                retry_after: Duration::from_secs(3)
            }
        );
    }

    #[tokio::test]
    async fn lake_engine_the_call_carries_the_org_and_the_token_the_controller_serves() {
        let control = FakeControl::default();
        let engine = engine(control.client().await);
        let org = OrgId::new("acme-co");

        let token = engine.token(&org).await.expect("token");
        let request = engine.request(&token, &org, ()).expect("request");
        assert_eq!(control.query_calls(), 1);

        let metadata = request.metadata();
        assert_eq!(
            metadata
                .get(ORG_HEADER)
                .expect("org")
                .to_str()
                .expect("ascii"),
            "acme-co"
        );
        let bearer = metadata.get("authorization").expect("authorization");
        assert_eq!(bearer.to_str().expect("ascii"), "Bearer qt-acme-co");
        assert!(bearer.is_sensitive());
    }

    /// V14: what arrives is counted, and an answer with no room left is not read on.
    #[tokio::test]
    async fn p1313_lake_engine_counts_an_answer_as_it_arrives() {
        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..100_000));
        let batch = RecordBatch::try_from_iter([("id", ids)]).expect("batch");
        let sent =
            || FlightDataEncoderBuilder::new().build(futures::stream::iter([Ok(batch.clone())]));
        let engine = engine(dead_controller());
        let memory = AnswerMemory::default();

        let room = memory.room();
        let read = engine.decoded(counted(sent(), room.clone())).await;
        let rows: usize = read.expect("room").iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 100_000);
        // The 800 kB of the ids are counted: that much less than the limit is left.
        assert!(!room.take((64 << 20) - 800_000));

        let room = memory.room();
        assert!(room.take((64 << 20) - 1_000));
        let refused = engine.decoded(counted(sent(), room)).await;
        assert!(refused.is_err(), "{refused:?}");
    }

    #[test]
    fn lake_engine_rows_render_as_the_rest_array_with_explicit_nulls() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        )
        .expect("batch");

        let page = rows_json(&[batch]).expect("json");

        assert_eq!(page.rows, 2);
        assert_eq!(page.body, r#"[{"id":1,"note":"a"},{"id":2,"note":null}]"#);
        assert_eq!(rows_json(&[]).expect("empty").body, "[]");
    }
}
