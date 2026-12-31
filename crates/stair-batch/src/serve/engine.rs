// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::error::DataFusionError;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{RecordBatchStream, SendableRecordBatchStream};
use futures::Stream;
use stair_metrics::Timer;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::Sleep;

use super::plan_cache::{PlanCache, PlannedStatement};
use super::read_metrics::{LakeReadStage, lake_read_stage};
use super::session::AdHocSession;
use super::{OrgCatalog, QueryEngine, QueryError};
use crate::session::BatchRuntime;

/// How long one statement may run before its stream is cancelled (P12.37 D-IC14). Unmeasured.
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// Real [`QueryEngine`]. Owns the semaphore; the trait cannot skip it.
pub struct AdHocEngine<C: OrgCatalog> {
    runtime: Arc<BatchRuntime>,
    catalog: C,
    semaphore: Arc<Semaphore>,
    timeout: Duration,
    plans: Arc<PlanCache>,
}

impl<C: OrgCatalog> AdHocEngine<C> {
    /// `limit` concurrent `stream` executions. `schema_of` is uncounted.
    #[must_use]
    pub fn new(runtime: Arc<BatchRuntime>, catalog: C, limit: NonZeroUsize) -> Self {
        Self {
            runtime,
            catalog,
            semaphore: Arc::new(Semaphore::new(limit.get())),
            timeout: DEFAULT_STATEMENT_TIMEOUT,
            plans: Arc::default(),
        }
    }

    /// Cancel a statement's stream with a resource error once `timeout` has passed since it
    /// started.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn session_for(&self, org: &str) -> Result<AdHocSession, QueryError> {
        let schemas = self
            .catalog
            .schemas(org)?
            .ok_or_else(|| QueryError::UnknownOrg {
                org: org.to_owned(),
            })?;
        AdHocSession::build(&self.runtime, schemas)
    }
}

#[async_trait]
impl<C: OrgCatalog> QueryEngine for AdHocEngine<C> {
    /// Keeps the logical plan for one later [`Self::stream`] of the same org and SQL.
    async fn schema_of(&self, org: &str, sql: &str) -> Result<SchemaRef, QueryError> {
        let session = self.session_for(org)?;
        let org = org.to_owned();
        let sql = sql.to_owned();
        let plans = Arc::clone(&self.plans);
        join_plan(tokio::task::spawn(async move {
            let planned = PlannedStatement::plan(session, &sql).await?;
            let schema = planned.schema();
            plans.insert(&org, &sql, planned);
            Ok(schema)
        }))
        .await
    }

    async fn stream(&self, org: &str, sql: &str) -> Result<QueryStream, QueryError> {
        let start = match self.plans.take(org, sql) {
            Some(planned) => Start::Planned(Box::new(planned)),
            None => Start::Fresh(self.session_for(org)?),
        };
        let sql = sql.to_owned();
        let semaphore = Arc::clone(&self.semaphore);
        let timeout = self.timeout;
        join_plan(tokio::task::spawn(async move {
            let planned = match start {
                Start::Planned(planned) => *planned,
                Start::Fresh(session) => PlannedStatement::plan(session, &sql).await?,
            };
            let (session, dataframe) = planned.into_parts();
            let timer = Timer::start();
            let (_schema, plan) = AdHocSession::physical_plan(dataframe).await?;
            lake_read_stage(LakeReadStage::PhysicalPlan, timer);
            let permit = semaphore
                .acquire_owned()
                .await
                .map_err(|_| QueryError::Internal {
                    detail: "query semaphore closed".into(),
                })?;
            let inner = session.execute(plan)?;
            Ok(QueryStream {
                inner,
                _permit: Some(permit),
                _session: Some(session),
                deadline: Some(Box::pin(tokio::time::sleep(timeout))),
                expired: false,
            })
        }))
        .await
    }
}

/// Where a `stream` starts: from the plan `schema_of` kept, or from a session with nothing planned.
enum Start {
    Planned(Box<PlannedStatement>),
    Fresh(AdHocSession),
}

/// Coalesced record-batch stream. Drop releases the permit and the session.
pub struct QueryStream {
    inner: SendableRecordBatchStream,
    _permit: Option<OwnedSemaphorePermit>,
    _session: Option<AdHocSession>,
    deadline: Option<Pin<Box<Sleep>>>,
    expired: bool,
}

impl QueryStream {
    fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            inner: Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter(batches.into_iter().map(Ok::<_, DataFusionError>)),
            )),
            _permit: None,
            _session: None,
            deadline: None,
            expired: false,
        }
    }

    /// Schema of the planned statement. Present even for a zero-row result.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        RecordBatchStream::schema(&*self.inner)
    }
}

/// In-memory [`QueryEngine`]. No permit, no session, no [`BatchRuntime`].
pub struct MemQueryEngine {
    orgs: BTreeMap<String, (SchemaRef, Vec<RecordBatch>)>,
    fail_next: Mutex<Option<QueryError>>,
}

impl MemQueryEngine {
    /// Answer from this org map. SQL is ignored.
    #[must_use]
    pub fn new(orgs: BTreeMap<String, (SchemaRef, Vec<RecordBatch>)>) -> Self {
        Self {
            orgs,
            fail_next: Mutex::new(None),
        }
    }

    /// Next `schema_of` or `stream` returns `err`, then the knob clears.
    pub fn fail_next(&self, err: QueryError) {
        *self.fail_next.lock().expect("MemQueryEngine fail_next") = Some(err);
    }

    fn take_fail(&self) -> Option<QueryError> {
        self.fail_next
            .lock()
            .expect("MemQueryEngine fail_next")
            .take()
    }
}

#[async_trait]
impl QueryEngine for MemQueryEngine {
    async fn schema_of(&self, org: &str, _sql: &str) -> Result<SchemaRef, QueryError> {
        if let Some(err) = self.take_fail() {
            return Err(err);
        }
        self.orgs
            .get(org)
            .map(|(schema, _)| Arc::clone(schema))
            .ok_or_else(|| QueryError::UnknownOrg {
                org: org.to_owned(),
            })
    }

    async fn stream(&self, org: &str, _sql: &str) -> Result<QueryStream, QueryError> {
        if let Some(err) = self.take_fail() {
            return Err(err);
        }
        let (schema, batches) = self.orgs.get(org).ok_or_else(|| QueryError::UnknownOrg {
            org: org.to_owned(),
        })?;
        Ok(QueryStream::from_batches(
            Arc::clone(schema),
            batches.clone(),
        ))
    }
}

impl Stream for QueryStream {
    type Item = Result<RecordBatch, QueryError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.expired {
            return Poll::Ready(None);
        }
        if let Some(deadline) = this.deadline.as_mut()
            && deadline.as_mut().poll(cx).is_ready()
        {
            this.expired = true;
            return Poll::Ready(Some(Err(QueryError::Exec(
                DataFusionError::ResourcesExhausted("statement timeout".into()),
            ))));
        }
        this.inner
            .as_mut()
            .poll_next(cx)
            .map(|item| item.map(|r| r.map_err(QueryError::from_exec)))
    }
}

/// Aborts the plan task if the caller drops before `join`.
struct AbortOnDrop<T> {
    handle: Option<JoinHandle<T>>,
}

impl<T> AbortOnDrop<T> {
    fn new(handle: JoinHandle<T>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn join(mut self) -> Result<T, JoinError> {
        match self.handle.take() {
            Some(handle) => handle.await,
            None => unreachable!("AbortOnDrop::join consumes the handle"),
        }
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

async fn join_plan<T>(handle: JoinHandle<Result<T, QueryError>>) -> Result<T, QueryError> {
    match AbortOnDrop::new(handle).join().await {
        Ok(result) => result,
        Err(err) => Err(QueryError::from_join(err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;

    fn slow_stream(delay: Duration, timeout: Duration) -> QueryStream {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from(vec![1]))],
        )
        .expect("batch");
        let rows = futures::stream::once(async move {
            tokio::time::sleep(delay).await;
            Ok::<_, DataFusionError>(batch)
        });
        QueryStream {
            inner: Box::pin(RecordBatchStreamAdapter::new(schema, rows)),
            _permit: None,
            _session: None,
            deadline: Some(Box::pin(tokio::time::sleep(timeout))),
            expired: false,
        }
    }

    #[tokio::test(start_paused = true)]
    async fn lake_read_a_statement_past_the_timeout_is_cancelled() {
        let mut stream = slow_stream(Duration::from_secs(31), DEFAULT_STATEMENT_TIMEOUT);

        let first = stream.next().await.expect("an item");

        let err = first.expect_err("timed out");
        assert_eq!(err.kind(), crate::QueryErrorKind::ResourceExhausted);
        assert!(
            stream.next().await.is_none(),
            "the stream ends after the error"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn lake_read_a_statement_just_inside_the_timeout_returns_rows() {
        let mut stream = slow_stream(Duration::from_secs(29), DEFAULT_STATEMENT_TIMEOUT);

        let first = stream.next().await.expect("an item").expect("rows");

        assert_eq!(first.num_rows(), 1);
    }

    #[test]
    fn lake_read_the_default_timeout_is_thirty_seconds() {
        assert_eq!(DEFAULT_STATEMENT_TIMEOUT, Duration::from_secs(30));
    }
}
