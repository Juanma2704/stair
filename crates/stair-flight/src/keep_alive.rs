// SPDX-License-Identifier: Apache-2.0
//! Schema-aware keep-alive plus server-side `grpc-timeout` (W6).

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use arrow::ipc::convert::fb_to_schema;
use arrow::ipc::root_as_message;
use arrow::ipc::writer::{
    CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions,
};
use arrow::record_batch::RecordBatch;
use arrow_flight::FlightData;
use futures::Stream;
use tokio::time::{Instant, Sleep};
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::error::RpcError;

const KEEP_ALIVE: Duration = Duration::from_secs(5);

pub(crate) struct KeepAlive {
    inner: Pin<Box<dyn Stream<Item = Result<FlightData, Status>> + Send>>,
    silence: Pin<Box<Sleep>>,
    deadline: Option<Pin<Box<Sleep>>>,
    schema: Option<SchemaRef>,
    org: Option<String>,
}

impl KeepAlive {
    pub(crate) fn wrap(
        inner: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
        timeout: Option<Duration>,
        org: Option<String>,
    ) -> Self {
        Self {
            inner: Box::pin(inner),
            silence: Box::pin(tokio::time::sleep(KEEP_ALIVE)),
            deadline: timeout.map(|d| Box::pin(tokio::time::sleep(d))),
            schema: None,
            org,
        }
    }
}

/// Absent → `None`. Malformed or repeated → [`RpcError::MalformedTimeout`].
pub(crate) fn parse_grpc_timeout(metadata: &MetadataMap) -> Result<Option<Duration>, RpcError> {
    let mut values = metadata.get_all("grpc-timeout").iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(RpcError::MalformedTimeout);
    }
    let raw = value.to_str().map_err(|_| RpcError::MalformedTimeout)?;
    parse_timeout_str(raw)
}

fn parse_timeout_str(raw: &str) -> Result<Option<Duration>, RpcError> {
    if raw.is_empty() {
        return Err(RpcError::MalformedTimeout);
    }
    let (digits, unit) = raw.split_at(raw.len() - 1);
    if digits.is_empty() || digits.len() > 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(RpcError::MalformedTimeout);
    }
    let n: u64 = digits.parse().map_err(|_| RpcError::MalformedTimeout)?;
    let duration = match unit {
        "H" => Duration::from_secs(n.saturating_mul(3600)),
        "M" => Duration::from_secs(n.saturating_mul(60)),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return Err(RpcError::MalformedTimeout),
    };
    Ok(Some(duration))
}

fn schema_from_flight_data(data: &FlightData) -> Option<SchemaRef> {
    let message = root_as_message(&data.data_header).ok()?;
    let ipc_schema = message.header_as_schema()?;
    Some(Arc::new(fb_to_schema(ipc_schema)))
}

fn empty_batch_flight_data(schema: &SchemaRef) -> Result<FlightData, RpcError> {
    let batch = RecordBatch::new_empty(Arc::clone(schema));
    let generator = IpcDataGenerator::default();
    let mut dict_tracker = DictionaryTracker::new(false);
    let mut compression = CompressionContext::default();
    let (_dicts, encoded) = generator
        .encode(
            &batch,
            &mut dict_tracker,
            &IpcWriteOptions::default(),
            &mut compression,
        )
        .map_err(|_| RpcError::EncoderFault)?;
    Ok(FlightData {
        data_header: encoded.ipc_message.into(),
        data_body: encoded.arrow_data.into(),
        ..Default::default()
    })
}

impl Stream for KeepAlive {
    type Item = Result<FlightData, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if let Some(deadline) = this.deadline.as_mut()
            && deadline.as_mut().poll(cx).is_ready()
        {
            this.deadline = None;
            let status = RpcError::TimeoutElapsed.into_status("do_get", this.org.as_deref());
            return Poll::Ready(Some(Err(status)));
        }

        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(data))) => {
                if this.schema.is_none() {
                    this.schema = schema_from_flight_data(&data);
                }
                this.silence.as_mut().reset(Instant::now() + KEEP_ALIVE);
                return Poll::Ready(Some(Ok(data)));
            }
            Poll::Ready(Some(Err(err))) => return Poll::Ready(Some(Err(err))),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => {}
        }

        match this.silence.as_mut().poll(cx) {
            Poll::Ready(()) => {
                this.silence.as_mut().reset(Instant::now() + KEEP_ALIVE);
                if let Some(schema) = this.schema.as_ref() {
                    match empty_batch_flight_data(schema) {
                        Ok(data) => Poll::Ready(Some(Ok(data))),
                        Err(err) => {
                            Poll::Ready(Some(Err(err.into_status("do_get", this.org.as_deref()))))
                        }
                    }
                } else {
                    let _ = this.silence.as_mut().poll(cx);
                    Poll::Pending
                }
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};

    use arrow::datatypes::{DataType, Field, Schema};
    use arrow_flight::encode::FlightDataEncoderBuilder;
    use futures::{FutureExt, StreamExt, TryStreamExt};
    use tonic::Code;

    fn poll_once<S: Stream + Unpin>(stream: &mut S) -> Poll<Option<S::Item>> {
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        Pin::new(stream).poll_next(&mut cx)
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]))
    }

    #[test]
    fn parse_grpc_timeout_absent_ok_malformed_units() {
        let empty = MetadataMap::new();
        assert_eq!(parse_grpc_timeout(&empty).expect("absent"), None);

        let mut ok = MetadataMap::new();
        ok.insert("grpc-timeout", "100m".parse().expect("meta"));
        assert_eq!(
            parse_grpc_timeout(&ok).expect("100m"),
            Some(Duration::from_millis(100))
        );

        let mut bad = MetadataMap::new();
        bad.insert("grpc-timeout", "nope".parse().expect("meta"));
        assert!(matches!(
            parse_grpc_timeout(&bad),
            Err(RpcError::MalformedTimeout)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn f14_filler_only_after_schema() {
        let mut silent = KeepAlive::wrap(
            futures::stream::pending::<Result<FlightData, Status>>(),
            None,
            None,
        );
        assert!(poll_once(&mut silent).is_pending());
        tokio::time::advance(KEEP_ALIVE + Duration::from_secs(1)).await;
        assert!(
            poll_once(&mut silent).is_pending(),
            "filler must not fire before a schema message"
        );

        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(schema())
            .build(futures::stream::pending::<
                Result<RecordBatch, arrow_flight::error::FlightError>,
            >())
            .map_err(Status::from);
        let mut live = KeepAlive::wrap(encoded, None, None);
        let first = live.next().await.expect("schema").expect("ok");
        assert!(
            schema_from_flight_data(&first).is_some(),
            "encoder seeds a schema message"
        );
        assert!(poll_once(&mut live).is_pending());
        tokio::time::advance(KEEP_ALIVE + Duration::from_secs(1)).await;
        let filler = live
            .next()
            .now_or_never()
            .expect("filler ready")
            .expect("item")
            .expect("ok");
        assert!(
            schema_from_flight_data(&filler).is_none(),
            "filler is an empty record batch, not a second schema"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn f15_grpc_timeout_elapsed() {
        let mut live = KeepAlive::wrap(
            futures::stream::pending::<Result<FlightData, Status>>(),
            Some(Duration::from_millis(100)),
            None,
        );
        assert!(poll_once(&mut live).is_pending());
        tokio::time::advance(Duration::from_millis(100)).await;
        let err = match poll_once(&mut live) {
            Poll::Ready(Some(Err(status))) => status,
            other => panic!("expected timeout error, got {other:?}"),
        };
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(err.message(), "grpc-timeout elapsed");
    }
}
