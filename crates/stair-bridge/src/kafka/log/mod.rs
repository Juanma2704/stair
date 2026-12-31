// SPDX-License-Identifier: Apache-2.0
//! `KafkaLog` (Phase 12 Log Stage 1): durable append over a pinned idempotent producer. It names
//! no stream and creates none: it appends to and reads any topic that exists (D-LT5, D-LT6).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::join_all;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer};
use rdkafka::types::RDKafkaErrorCode;
use stair_log::{
    AppendError, Appended, LogAppend, LogError, LogRecord, Partition, Position, StreamId,
};

use super::config::{ClientRole, KafkaConfig};
use super::error::{KafkaError, map_rdkafka};
use crate::ids::TopicName;
use errors::{Delivery, failed_delivery, map_delivery};
use position::{encode_ordinal, instance_bytes, next_ordinal, position_at, require_cluster_id};

mod errors;
mod position;
mod read;

/// Group id of assign-only reads; never committed.
pub(crate) const READ_GROUP_ID: &str = "stair-log-read";

/// Bound on the one cluster id fetch at connect.
pub(crate) const CLUSTER_ID_TIMEOUT: Duration = Duration::from_secs(10);

/// Durable append to Kafka: `acks=all`, idempotent, murmur2 (PD6).
///
/// `KafkaLog` is a [`LogAppend`] and, in Stage 1, never a `LogAdmin` (D-LT2).
///
/// ```
/// use stair_bridge::KafkaLog;
/// use stair_log::{LogAdmin, LogAppend};
///
/// fn needs_append<T: LogAppend>(_: &T) {}
/// fn control(log: &KafkaLog) {
///     needs_append(log);
/// }
/// ```
///
/// ```compile_fail,E0277
/// use stair_bridge::KafkaLog;
/// use stair_log::{LogAdmin, LogAppend};
///
/// fn needs_admin<T: LogAdmin>(_: &T) {}
/// fn attack(log: &KafkaLog) {
///     needs_admin(log);
/// }
/// ```
pub struct KafkaLog {
    config: KafkaConfig,
    cluster_id: String,
    producer: Mutex<Arc<FutureProducer>>,
}

impl KafkaLog {
    /// Builds the durable producer, reads the cluster id once, and refuses a
    /// broker without idempotent producer support.
    ///
    /// The idempotence check reads `fatal_error()` after the cluster id
    /// fetch. librdkafka raises `UnsupportedFeature` there once a connected
    /// broker lacks InitProducerId; that it is already raised by then is
    /// inferred from the librdkafka source, not observed (U-LT2). A miss is
    /// safe: a producer in that state fails every record with `Fatal`, which
    /// `append` reports as `OutcomeUnknown`.
    ///
    /// # Errors
    ///
    /// [`KafkaError`] when the config is invalid, the cluster id is missing or
    /// empty, or the broker lacks idempotent producer support.
    pub async fn connect(config: &KafkaConfig) -> Result<Self, KafkaError> {
        let producer = Arc::new(build_producer(config)?);
        let probe = Arc::clone(&producer);
        // `fetch_cluster_id` blocks for up to `CLUSTER_ID_TIMEOUT`.
        let (cluster_id, fatal) = tokio::task::spawn_blocking(move || {
            let client = probe.client();
            let cluster_id = client.fetch_cluster_id(CLUSTER_ID_TIMEOUT);
            (cluster_id, client.fatal_error().map(|(code, _)| code))
        })
        .await
        .map_err(KafkaError::broker)?;
        require_idempotent(fatal)?;
        Ok(Self {
            config: config.clone(),
            cluster_id: require_cluster_id(cluster_id)?,
            producer: Mutex::new(producer),
        })
    }

    /// The stream instance of `topic`: `cluster_id ‖ 0x00 ‖ topic name` (D-LT5).
    fn instance_of(&self, topic: &TopicName) -> Bytes {
        instance_bytes(&self.cluster_id, topic.as_str())
    }

    fn current_producer(&self) -> Arc<FutureProducer> {
        Arc::clone(&self.producer.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Replaces `used` after a fatal producer error. A failed rebuild keeps it.
    fn replace_producer(&self, used: &Arc<FutureProducer>) {
        swap_if_current(&self.producer, used, || {
            build_producer(&self.config)
                .inspect_err(|err| tracing::warn!(%err, "durable producer rebuild failed"))
                .ok()
                .map(Arc::new)
        });
    }
}

#[async_trait]
impl LogAppend for KafkaLog {
    async fn append(
        &self,
        stream: &StreamId,
        records: &[LogRecord],
    ) -> Vec<Result<Appended, AppendError>> {
        if records.is_empty() {
            return Vec::new();
        }
        let topic = TopicName::new(stream.as_str());
        let instance = self.instance_of(&topic);
        let producer = self.current_producer();
        let enqueued: Vec<_> = records
            .iter()
            .map(|record| enqueue(&producer, topic.as_str(), record))
            .collect();
        let results = join_all(enqueued.into_iter().map(|sent| async {
            match sent {
                Ok(delivery) => settle(delivery, &instance).await,
                Err(refusal) => Err(refusal),
            }
        }))
        .await;
        if producer.client().fatal_error().is_some() {
            self.replace_producer(&producer);
        }
        results
    }

    fn boundary_at(&self, stream: &StreamId, next: i64) -> Result<Position, LogError> {
        let topic = TopicName::new(stream.as_str());
        let instance = self.instance_of(&topic);
        position_at(&instance, encode_ordinal(next)?)
    }
}

fn build_producer(config: &KafkaConfig) -> Result<FutureProducer, KafkaError> {
    config
        .to_rdkafka(ClientRole::DurableProducer)?
        .create()
        .map_err(map_rdkafka)
}

/// A fatal error at connect means the producer cannot run idempotently.
/// Fixture (U-LT2, from librdkafka `rdkafka_idempotence.c`): a broker below
/// Kafka 0.11 gives `UnsupportedFeature` ("Idempotent producer not supported
/// by any of the N connected broker(s)"); an idempotent broker gives `None`.
fn require_idempotent(fatal: Option<RDKafkaErrorCode>) -> Result<(), KafkaError> {
    match fatal {
        Some(_) => Err(KafkaError::config("enable.idempotence")),
        None => Ok(()),
    }
}

/// Swaps `slot` to `build()` only while it still holds `used`, so two batches
/// that saw the same fatal error make one swap.
fn swap_if_current<T>(
    slot: &Mutex<Arc<T>>,
    used: &Arc<T>,
    build: impl FnOnce() -> Option<Arc<T>>,
) -> bool {
    let mut current = slot.lock().unwrap_or_else(PoisonError::into_inner);
    if !Arc::ptr_eq(&current, used) {
        return false;
    }
    let Some(fresh) = build() else {
        return false;
    };
    *current = fresh;
    true
}

fn enqueue(
    producer: &FutureProducer,
    topic: &str,
    record: &LogRecord,
) -> Result<DeliveryFuture, AppendError> {
    let mut send = FutureRecord::<[u8], [u8]>::to(topic).key(record.key.as_ref());
    if let Some(value) = &record.value {
        send = send.payload(value.as_ref());
    }
    producer.send_result(send).map_err(|(err, _)| {
        map_delivery(failed_delivery(&err, false))
            .err()
            .unwrap_or(AppendError::Unavailable)
    })
}

async fn settle(delivery: DeliveryFuture, instance: &Bytes) -> Result<Appended, AppendError> {
    let (partition, outcome) = match delivery.await {
        Ok(Ok((partition, offset))) => (partition, Delivery::Acked { offset }),
        Ok(Err((err, _message))) => (-1, failed_delivery(&err, true)),
        Err(_canceled) => (-1, Delivery::Canceled),
    };
    appended(partition, outcome, instance)
}

/// An acknowledged record that cannot be named by a position is
/// `OutcomeUnknown`: it may be in the log.
fn appended(partition: i32, outcome: Delivery, instance: &Bytes) -> Result<Appended, AppendError> {
    let offset = map_delivery(outcome)?;
    let partition = u32::try_from(partition).map_err(|_| AppendError::OutcomeUnknown)?;
    Ok(Appended {
        partition: Partition::new(partition),
        position: boundary(instance, encode_ordinal(offset))?,
        next: boundary(instance, next_ordinal(offset))?,
    })
}

fn boundary(instance: &Bytes, ordinal: Result<[u8; 8], LogError>) -> Result<Position, AppendError> {
    ordinal
        .and_then(|ordinal| position_at(instance, ordinal))
        .map_err(|_| AppendError::OutcomeUnknown)
}

#[cfg(test)]
mod tests {
    use stair_log::{Fault, MemLog, RefusedReason};

    use super::*;

    const SECRET_VALUE: &str = "SECRET-VALUE-0042";

    #[test]
    fn constants_match_the_program() {
        assert_eq!(READ_GROUP_ID, "stair-log-read");
        assert_eq!(CLUSTER_ID_TIMEOUT, Duration::from_secs(10));
    }

    #[test]
    fn swap_happens_once_for_the_current_producer() {
        let first = Arc::new(1);
        let slot = Mutex::new(Arc::clone(&first));
        assert!(swap_if_current(&slot, &first, || Some(Arc::new(2))));
        assert_eq!(**slot.lock().expect("lock"), 2);
    }

    #[test]
    fn stale_caller_does_not_replace_a_newer_producer() {
        let stale = Arc::new(1);
        let newer = Arc::new(2);
        let slot = Mutex::new(Arc::clone(&newer));
        assert!(!swap_if_current(&slot, &stale, || panic!(
            "built for a stale caller"
        )));
        assert!(Arc::ptr_eq(&slot.lock().expect("lock"), &newer));
    }

    #[test]
    fn two_callers_with_the_same_stale_arc_swap_once() {
        let stale = Arc::new(1);
        let slot = Mutex::new(Arc::clone(&stale));
        let mut builds = 0;
        let swaps = (0..2)
            .filter(|_| {
                swap_if_current(&slot, &stale, || {
                    builds += 1;
                    Some(Arc::new(2))
                })
            })
            .count();
        assert_eq!((swaps, builds), (1, 1));
    }

    #[test]
    fn failed_rebuild_keeps_the_current_producer() {
        let current = Arc::new(1);
        let slot = Mutex::new(Arc::clone(&current));
        assert!(!swap_if_current(&slot, &current, || None));
        assert!(Arc::ptr_eq(&slot.lock().expect("lock"), &current));
    }

    #[test]
    fn broker_without_idempotence_is_refused() {
        // Fixture from the librdkafka source (U-LT2), not from a live broker.
        let err =
            require_idempotent(Some(RDKafkaErrorCode::UnsupportedFeature)).expect_err("refused");
        assert!(matches!(err, KafkaError::Config { field } if field == "enable.idempotence"));
    }

    #[test]
    fn idempotent_broker_is_accepted() {
        assert!(require_idempotent(None).is_ok());
    }

    #[test]
    fn ack_becomes_position_and_next_of_the_same_instance() {
        let instance = instance_bytes("c1", "ab");
        let ok = appended(3, Delivery::Acked { offset: 41 }, &instance).expect("appended");
        assert_eq!(ok.partition, Partition::new(3));
        assert!(ok.position.same_instance(&ok.next));
        assert_eq!(ok.position.compare(&ok.next), Ok(std::cmp::Ordering::Less));
        assert_eq!(
            &ok.position.to_bytes(),
            &Position::new(
                instance.clone(),
                Bytes::copy_from_slice(&41u64.to_be_bytes()),
                Bytes::new(),
            )
            .expect("position")
            .to_bytes()
        );
    }

    #[test]
    fn invalid_offset_never_yields_a_position() {
        let instance = instance_bytes("c1", "ab");
        for offset in [-1, -1001] {
            assert_eq!(
                appended(0, Delivery::Acked { offset }, &instance),
                Err(AppendError::OutcomeUnknown)
            );
        }
        assert_eq!(
            appended(-1, Delivery::Acked { offset: 0 }, &instance),
            Err(AppendError::OutcomeUnknown)
        );
    }

    #[test]
    fn errors_carry_no_record_bytes() {
        let faults = [
            Fault::LoseAck,
            Fault::RetryDuplicate,
            Fault::Unavailable,
            Fault::Refuse(RefusedReason::NotDurable),
        ];
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        for fault in faults {
            let log = MemLog::new(1);
            let stream = log.create_stream("s");
            log.inject(fault);
            let record = LogRecord {
                key: Bytes::from_static(b"k"),
                value: Some(Bytes::from_static(SECRET_VALUE.as_bytes())),
            };
            for result in runtime.block_on(log.append(&stream, &[record])) {
                if let Err(err) = result {
                    assert!(!format!("{err:?}{err}").contains(SECRET_VALUE));
                }
            }
        }
    }

    fn offline_log() -> KafkaLog {
        let config = KafkaConfig::new("127.0.0.1:1");
        KafkaLog {
            producer: Mutex::new(Arc::new(build_producer(&config).expect("producer"))),
            config,
            cluster_id: "c1".into(),
        }
    }

    #[tokio::test]
    async fn empty_batch_does_no_io() {
        let log = offline_log();
        assert!(log.append(&StreamId::new("any"), &[]).await.is_empty());
    }

    #[tokio::test]
    async fn the_instance_is_cluster_id_zero_byte_and_the_full_topic_name() {
        let log = offline_log();
        let plain = log
            .boundary_at(&StreamId::new("plant.line"), 1)
            .expect("boundary");
        assert_eq!(plain.instance(), b"c1\0plant.line");
    }

    #[tokio::test]
    async fn two_topics_that_share_a_suffix_have_different_instances() {
        let log = offline_log();
        let one = log
            .boundary_at(&StreamId::new("org1.orders.aaaa"), 1)
            .expect("boundary");
        let other = log
            .boundary_at(&StreamId::new("org2.orders.aaaa"), 1)
            .expect("boundary");
        assert_ne!(one.instance(), other.instance());
        assert_eq!(one.compare(&other), Err(LogError::ForeignPosition));
    }
}
