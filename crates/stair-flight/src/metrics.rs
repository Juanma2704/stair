// SPDX-License-Identifier: Apache-2.0
//! The worker's query front (P13.9 ticket 6): every Flight SQL call by RPC and gRPC code, its
//! latency, and for `do_get` the whole query from the call to the stream's end, with the rows
//! and batches it returned. A stream the client drops before its end is `cancelled`.

use std::pin::Pin;
use std::sync::LazyLock;
use std::task::{Context, Poll};

use arrow::record_batch::RecordBatch;
use futures::Stream;
use stair_metrics::{
    BATCH_ROWS, Counter, EncodeLabelSet, Family, Histogram, Timer, Unit, histogram, label_values,
    latency, slow_latency,
};
use tonic::Code;

label_values! {
    /// A Flight RPC this service answers.
    pub(crate) enum Rpc {
        GetFlightInfo => "get_flight_info",
        GetSchema => "get_schema",
        DoGet => "do_get",
    }
}

label_values! {
    /// How a `do_get` stream ended.
    pub(crate) enum StreamEnd {
        Complete => "complete",
        Error => "error",
        Cancelled => "cancelled",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RpcLabels {
    rpc: Rpc,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CodeLabels {
    rpc: Rpc,
    /// The gRPC status code in snake case, a closed set of seventeen.
    code: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EndLabels {
    outcome: StreamEnd,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct FlightMetrics {
    calls: Family<CodeLabels, Counter>,
    call_duration: Histograms<RpcLabels>,
    queries: Family<EndLabels, Counter>,
    query_duration: Histograms<EndLabels>,
    rows: Counter,
    batches: Counter,
    batch_rows: Histogram,
}

static FLIGHT: LazyLock<FlightMetrics> = LazyLock::new(|| {
    let metrics = FlightMetrics {
        calls: Family::default(),
        call_duration: Family::new_with_constructor(latency),
        queries: Family::default(),
        query_duration: Family::new_with_constructor(slow_latency),
        rows: Counter::default(),
        batches: Counter::default(),
        batch_rows: histogram(BATCH_ROWS),
    };
    let mut registry = stair_metrics::registry();
    registry.register(
        "flight_requests",
        "Flight SQL calls by RPC and gRPC code; a do_get counts when its stream is set up",
        metrics.calls.clone(),
    );
    registry.register_with_unit(
        "flight_request_duration",
        "Flight SQL call latency by RPC; for do_get, the time to plan and open the stream",
        Unit::Seconds,
        metrics.call_duration.clone(),
    );
    registry.register(
        "flight_queries",
        "do_get streams by how they ended",
        metrics.queries.clone(),
    );
    registry.register_with_unit(
        "flight_query_duration",
        "do_get from the call to the stream's end, the client's reading included",
        Unit::Seconds,
        metrics.query_duration.clone(),
    );
    registry.register(
        "flight_rows",
        "Rows streamed to Flight SQL clients",
        metrics.rows.clone(),
    );
    registry.register(
        "flight_batches",
        "Record batches streamed to Flight SQL clients",
        metrics.batches.clone(),
    );
    registry.register(
        "flight_batch_rows",
        "Rows in one streamed record batch",
        metrics.batch_rows.clone(),
    );
    metrics
});

/// Registers the families, so they show on the first scrape.
pub fn init() {
    LazyLock::force(&FLIGHT);
}

/// The snake-case name of a gRPC code.
fn code_name(code: Code) -> &'static str {
    match code {
        Code::Ok => "ok",
        Code::Cancelled => "cancelled",
        Code::Unknown => "unknown",
        Code::InvalidArgument => "invalid_argument",
        Code::DeadlineExceeded => "deadline_exceeded",
        Code::NotFound => "not_found",
        Code::AlreadyExists => "already_exists",
        Code::PermissionDenied => "permission_denied",
        Code::ResourceExhausted => "resource_exhausted",
        Code::FailedPrecondition => "failed_precondition",
        Code::Aborted => "aborted",
        Code::OutOfRange => "out_of_range",
        Code::Unimplemented => "unimplemented",
        Code::Internal => "internal",
        Code::Unavailable => "unavailable",
        Code::DataLoss => "data_loss",
        Code::Unauthenticated => "unauthenticated",
    }
}

/// Records one answered call (for `do_get`, its setup).
pub(crate) fn answered<T>(rpc: Rpc, timer: Timer, result: &Result<T, tonic::Status>) {
    let code = result
        .as_ref()
        .map_or_else(tonic::Status::code, |_| Code::Ok);
    timer.observe(&FLIGHT.call_duration.get_or_create(&RpcLabels { rpc }));
    FLIGHT
        .calls
        .get_or_create(&CodeLabels {
            rpc,
            code: code_name(code),
        })
        .inc();
}

/// A query's batches, counted as they pass; the query is recorded once, at its end or drop.
pub(crate) struct Watched<S> {
    inner: S,
    timer: Option<Timer>,
}

impl<S> Watched<S> {
    /// Watches `inner`, timing from `timer` (started when the call arrived).
    pub(crate) fn new(inner: S, timer: Timer) -> Self {
        Watched {
            inner,
            timer: Some(timer),
        }
    }

    fn end(&mut self, outcome: StreamEnd) {
        if let Some(timer) = self.timer.take() {
            let labels = EndLabels { outcome };
            timer.observe(&FLIGHT.query_duration.get_or_create(&labels));
            FLIGHT.queries.get_or_create(&labels).inc();
        }
    }
}

impl<S, E> Stream for Watched<S>
where
    S: Stream<Item = Result<RecordBatch, E>> + Unpin,
{
    type Item = Result<RecordBatch, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        match &polled {
            Poll::Ready(Some(Ok(batch))) => {
                let rows = batch.num_rows() as u64;
                FLIGHT.rows.inc_by(rows);
                FLIGHT.batches.inc();
                FLIGHT.batch_rows.observe(rows as f64);
            }
            Poll::Ready(Some(Err(_))) => self.end(StreamEnd::Error),
            Poll::Ready(None) => self.end(StreamEnd::Complete),
            Poll::Pending => {}
        }
        polled
    }
}

impl<S> Drop for Watched<S> {
    fn drop(&mut self) {
        self.end(StreamEnd::Cancelled);
    }
}

#[cfg(test)]
pub(crate) fn queries(outcome: StreamEnd) -> u64 {
    FLIGHT.queries.get_or_create(&EndLabels { outcome }).get()
}

#[cfg(test)]
pub(crate) fn calls(rpc: Rpc, code: Code) -> u64 {
    FLIGHT
        .calls
        .get_or_create(&CodeLabels {
            rpc,
            code: code_name(code),
        })
        .get()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::Int32Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;

    use super::*;

    fn batch(rows: i32) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from_iter_values(0..rows))],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn flight_metrics_count_rows_and_one_end_per_stream() {
        let (complete, cancelled) = (queries(StreamEnd::Complete), queries(StreamEnd::Cancelled));
        let rows = FLIGHT.rows.get();
        let items = vec![Ok::<_, ()>(batch(3)), Ok(batch(4))];
        let mut watched = Watched::new(futures::stream::iter(items), Timer::start());
        while watched.next().await.is_some() {}
        drop(watched);
        assert_eq!(queries(StreamEnd::Complete), complete + 1);
        assert!(FLIGHT.rows.get() >= rows + 7);
        let items = vec![Ok::<_, ()>(batch(1)), Ok(batch(1))];
        let mut early = Watched::new(futures::stream::iter(items), Timer::start());
        assert!(early.next().await.is_some());
        drop(early);
        assert_eq!(queries(StreamEnd::Cancelled), cancelled + 1);
    }

    #[tokio::test]
    async fn flight_metrics_follow_the_naming_rules() {
        init();
        let mut watched = Watched::new(
            futures::stream::iter([Ok::<_, ()>(batch(2))]),
            Timer::start(),
        );
        while watched.next().await.is_some() {}
        drop(watched);
        answered(Rpc::GetSchema, Timer::start(), &Ok::<(), tonic::Status>(()));
        answered(
            Rpc::DoGet,
            Timer::start(),
            &Err::<(), _>(tonic::Status::internal("x")),
        );
        stair_metrics::assert_clean();
    }
}
