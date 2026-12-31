// SPDX-License-Identifier: Apache-2.0
//! Stored positions and the Parse and egress adapter (core PD9).
//!
//! The store types hold a log boundary as opaque bytes (`write.rs`). This module
//! is where they meet `stair_log::Position`. A Parse or egress pump reads Kafka
//! directly, so [`to_log_record`] frames each consumed message with the same
//! shape `KafkaLog` uses: the instance, an 8-byte big-endian ordinal and an
//! empty lineage.

use bytes::Bytes;
use rdkafka::admin::AdminClient;
use rdkafka::client::DefaultClientContext;
use stair_log::{LogError, Partition, Position, Record};

use super::config::{ClientRole, KafkaConfig};
use super::error::{KafkaError, map_rdkafka};
use super::log::CLUSTER_ID_TIMEOUT;
use super::topic::{ConsumedMessage, Payload};
use crate::ids::TopicName;
use crate::write::StoredPosition;

/// Stream instance of a Parse or egress topic: `cluster_id ‖ 0x00 ‖ topic name`.
///
/// Their topics predate minted names, so there is no suffix (PD9). One cluster
/// id fetch, bounded by `CLUSTER_ID_TIMEOUT`.
///
/// # Errors
///
/// [`KafkaError`] when the config is invalid, the fetch fails, or the cluster
/// id is missing or empty (no empty-prefix fallback).
pub async fn topic_instance(
    config: &KafkaConfig,
    topic: &TopicName,
) -> Result<Vec<u8>, KafkaError> {
    let admin: AdminClient<DefaultClientContext> = config
        .to_rdkafka(ClientRole::Admin)?
        .create()
        .map_err(map_rdkafka)?;
    // `fetch_cluster_id` blocks for up to `CLUSTER_ID_TIMEOUT`.
    let cluster_id =
        tokio::task::spawn_blocking(move || admin.inner().fetch_cluster_id(CLUSTER_ID_TIMEOUT))
            .await
            .map_err(KafkaError::broker)?
            .filter(|id| !id.is_empty())
            .ok_or_else(|| KafkaError::config("cluster_id"))?;
    let mut instance = Vec::with_capacity(cluster_id.len() + 1 + topic.as_str().len());
    instance.extend_from_slice(cluster_id.as_bytes());
    instance.push(0);
    instance.extend_from_slice(topic.as_str().as_bytes());
    Ok(instance)
}

/// A consumed message as the neutral parser input.
///
/// `position` frames the message's offset and `next` the boundary after it,
/// both on `instance`. Payload bytes are the canonical encoding of the decoded
/// payload; only the framing is read by the pumps.
///
/// # Errors
///
/// [`LogError::InvalidPosition`] for a negative offset or a part longer than
/// the framing allows. A negative partition has no `stair_log::Partition`.
pub fn to_log_record(msg: &ConsumedMessage, instance: &[u8]) -> Result<Record, LogError> {
    let partition = u32::try_from(msg.partition.id()).map_err(|_| LogError::InvalidPosition)?;
    let next_offset = msg.offset.checked_add(1).ok_or(LogError::InvalidPosition)?;
    Ok(Record {
        partition: Partition::new(partition),
        position: boundary(instance, msg.offset)?,
        next: boundary(instance, next_offset)?,
        key: msg.key.as_ref().map(payload_bytes).unwrap_or_default(),
        value: msg.value.as_ref().map(payload_bytes),
    })
}

/// The boundary of `instance` at `offset`, framed as [`to_log_record`] frames
/// `position`. A ledger seed and a flush boundary use it.
///
/// # Errors
///
/// [`LogError::InvalidPosition`] for a negative offset or an oversize instance.
pub fn stored_boundary(instance: &[u8], offset: i64) -> Result<StoredPosition, LogError> {
    boundary(instance, offset).map(|position| StoredPosition::from(&position))
}

/// The offset a stored boundary of `instance` names.
///
/// # Errors
///
/// [`LogError::ForeignPosition`] for another instance (byte order never
/// resolves it); [`LogError::InvalidPosition`] for an ordinal that is not an
/// 8-byte non-negative offset.
pub fn boundary_offset(instance: &[u8], stored: &StoredPosition) -> Result<i64, LogError> {
    if stored.instance != instance {
        return Err(LogError::ForeignPosition);
    }
    let raw: [u8; 8] = stored
        .ordinal
        .as_slice()
        .try_into()
        .map_err(|_| LogError::InvalidPosition)?;
    i64::try_from(u64::from_be_bytes(raw)).map_err(|_| LogError::InvalidPosition)
}

fn boundary(instance: &[u8], offset: i64) -> Result<Position, LogError> {
    let ordinal = u64::try_from(offset).map_err(|_| LogError::InvalidPosition)?;
    Position::new(
        Bytes::copy_from_slice(instance),
        Bytes::copy_from_slice(&ordinal.to_be_bytes()),
        Bytes::new(),
    )
}

fn payload_bytes(payload: &Payload) -> Bytes {
    match payload {
        Payload::Bytes(bytes) => Bytes::copy_from_slice(bytes),
        Payload::Str(text) => Bytes::copy_from_slice(text.as_bytes()),
        Payload::Int(n) => Bytes::copy_from_slice(&n.to_be_bytes()),
        Payload::Double(n) => Bytes::copy_from_slice(&n.to_be_bytes()),
        Payload::Json(value) => Bytes::from(value.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use proptest::prelude::*;

    use super::super::topic::Partition as KafkaPartition;
    use super::*;

    fn message(offset: i64) -> ConsumedMessage {
        ConsumedMessage {
            topic: TopicName::new("t"),
            partition: KafkaPartition::new(3),
            offset,
            key: Some(Payload::Str("k".into())),
            value: Some(Payload::Json(serde_json::json!({"a": 1}))),
            timestamp_ms: 7,
            headers: Vec::new(),
        }
    }

    #[test]
    fn frames_position_and_next_from_consecutive_offsets_of_one_instance() {
        let first = to_log_record(&message(41), b"c\0t").expect("record");
        let second = to_log_record(&message(42), b"c\0t").expect("record");
        assert_eq!(first.partition, Partition::new(3));
        assert_eq!(first.position.ordinal(), &41u64.to_be_bytes());
        assert_eq!(first.next, second.position);
        assert_eq!(first.next.compare(&second.next), Ok(Ordering::Less));
    }

    #[test]
    fn two_topics_on_one_cluster_give_different_instances() {
        let one = to_log_record(&message(0), b"c\0one").expect("record");
        let other = to_log_record(&message(0), b"c\0two").expect("record");
        assert_eq!(
            one.position.compare(&other.position),
            Err(LogError::ForeignPosition)
        );
    }

    #[test]
    fn tombstone_keeps_an_absent_value_and_a_keyless_message_an_empty_key() {
        let mut tombstone = message(1);
        tombstone.value = None;
        tombstone.key = None;
        let record = to_log_record(&tombstone, b"c\0t").expect("record");
        assert!(record.value.is_none());
        assert!(record.key.is_empty());
    }

    #[test]
    fn stored_boundary_round_trips_and_refuses_another_instance() {
        let stored = stored_boundary(b"c\0t", 41).expect("boundary");
        assert_eq!(boundary_offset(b"c\0t", &stored), Ok(41));
        assert_eq!(
            boundary_offset(b"c\0other", &stored),
            Err(LogError::ForeignPosition)
        );
        let record = to_log_record(&message(41), b"c\0t").expect("record");
        assert_eq!(stored, StoredPosition::from(&record.position));
        assert_eq!(stored_boundary(b"c\0t", -1), Err(LogError::InvalidPosition));
    }

    #[test]
    fn negative_offset_is_not_a_position() {
        assert_eq!(
            to_log_record(&message(-1), b"c\0t").unwrap_err(),
            LogError::InvalidPosition
        );
    }

    proptest! {
        #[test]
        fn stored_position_order_equals_position_compare(
            left in 0i64..i64::MAX,
            right in 0i64..i64::MAX,
            same_instance in any::<bool>(),
        ) {
            let a = boundary(b"c\0one", left).expect("position");
            let b = boundary(if same_instance { b"c\0one" } else { b"c\0two" }, right)
                .expect("position");
            let stored_a = StoredPosition::from(&a);
            let stored_b = StoredPosition::from(&b);
            prop_assert_eq!(stored_a.cmp_within(&stored_b), a.compare(&b).ok());
            prop_assert_eq!(Position::try_from(&stored_a), Ok(a));
        }
    }
}
