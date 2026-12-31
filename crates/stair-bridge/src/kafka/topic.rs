// SPDX-License-Identifier: Apache-2.0
//! Topic declaration, codecs, messages, and [`TopicRegistry`].

use std::collections::BTreeMap;

use bytes::Bytes;
use serde::Serialize;

use crate::ids::TopicName;

use super::admin::TopicConfig;
use super::error::{KafkaError, RawBytes};

/// Closed codec set. Java-compatible big-endian framing for [`Codec::Int`] / [`Codec::Double`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Codec {
    /// Raw bytes.
    Bytes,
    /// UTF-8 text.
    Str,
    /// Signed 32-bit integer, 4-byte big-endian.
    Int,
    /// IEEE-754 binary64, 8-byte big-endian.
    Double,
    /// JSON. Encodes to bytes via `serde_json::to_vec`.
    Json,
}

/// Runtime payload. [`Payload::codec`] is the discriminant checked by [`Topic::serialize`].
#[derive(Debug, Clone, PartialEq)]
pub enum Payload {
    /// [`Codec::Bytes`].
    Bytes(Vec<u8>),
    /// [`Codec::Str`].
    Str(String),
    /// [`Codec::Int`].
    Int(i32),
    /// [`Codec::Double`].
    Double(f64),
    /// [`Codec::Json`].
    Json(serde_json::Value),
}

impl Payload {
    /// Discriminant of this payload.
    pub fn codec(&self) -> Codec {
        match self {
            Self::Bytes(_) => Codec::Bytes,
            Self::Str(_) => Codec::Str,
            Self::Int(_) => Codec::Int,
            Self::Double(_) => Codec::Double,
            Self::Json(_) => Codec::Json,
        }
    }

    /// Encode `v` as [`Payload::Json`].
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Serialize`] if `v` cannot be encoded as JSON.
    pub fn json<T: Serialize>(v: &T) -> Result<Self, KafkaError> {
        serde_json::to_value(v)
            .map(Self::Json)
            .map_err(|e| KafkaError::serialize(e.to_string()))
    }
}

impl From<Payload> for crate::write::StoredPayload {
    fn from(payload: Payload) -> Self {
        match payload {
            Payload::Bytes(bytes) => Self::Bytes(bytes),
            Payload::Str(text) => Self::Str(text),
            Payload::Int(n) => Self::Int(n),
            Payload::Double(n) => Self::Double(n),
            Payload::Json(value) => Self::Json(value.to_string()),
        }
    }
}

/// Produce payload after codecs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SerializedMessage {
    /// Encoded key, if any.
    pub key: Option<Bytes>,
    /// Encoded value, if any.
    pub value: Option<Bytes>,
}

/// Handler contract. `Payload` replaces Python's `Any`.
#[derive(Debug, Clone, PartialEq)]
pub struct ConsumedMessage {
    /// Topic the message was read from.
    pub topic: TopicName,
    /// Partition.
    pub partition: Partition,
    /// Offset.
    pub offset: i64,
    /// Decoded key.
    pub key: Option<Payload>,
    /// Decoded value.
    pub value: Option<Payload>,
    /// Broker timestamp in milliseconds, or `0` when unavailable.
    pub timestamp_ms: i64,
    /// Headers as `(key, value)` pairs.
    pub headers: Vec<(String, Vec<u8>)>,
}

/// Partition id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Partition(i32);

impl Partition {
    /// Wrap `id`.
    pub fn new(id: i32) -> Self {
        Self(id)
    }

    /// Inner id.
    pub fn id(self) -> i32 {
        self.0
    }
}

/// Borrowing view over a consumed message. No rdkafka type in the public fields.
pub struct RawMessage<'a> {
    view: MessageView<'a>,
}

enum MessageView<'a> {
    Broker(rdkafka::message::BorrowedMessage<'a>),
    #[cfg(test)]
    Parts(TestParts<'a>),
}

#[cfg(test)]
struct TestParts<'a> {
    topic: &'a str,
    partition: i32,
    offset: i64,
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
    timestamp_ms: i64,
}

#[cfg_attr(not(test), allow(clippy::infallible_destructuring_match))]
impl<'a> RawMessage<'a> {
    pub(crate) fn from_borrowed(msg: rdkafka::message::BorrowedMessage<'a>) -> Self {
        Self {
            view: MessageView::Broker(msg),
        }
    }

    #[cfg(test)]
    fn from_parts(
        topic: &'a str,
        partition: i32,
        offset: i64,
        key: Option<&'a [u8]>,
        value: Option<&'a [u8]>,
        timestamp_ms: i64,
    ) -> Self {
        Self {
            view: MessageView::Parts(TestParts {
                topic,
                partition,
                offset,
                key,
                value,
                timestamp_ms,
            }),
        }
    }

    /// Topic name.
    pub fn topic(&self) -> &str {
        match &self.view {
            MessageView::Broker(msg) => rdkafka::message::Message::topic(msg),
            #[cfg(test)]
            MessageView::Parts(parts) => parts.topic,
        }
    }

    /// Partition.
    pub fn partition(&self) -> Partition {
        match &self.view {
            MessageView::Broker(msg) => Partition::new(rdkafka::message::Message::partition(msg)),
            #[cfg(test)]
            MessageView::Parts(parts) => Partition::new(parts.partition),
        }
    }

    /// Offset.
    pub fn offset(&self) -> i64 {
        match &self.view {
            MessageView::Broker(msg) => rdkafka::message::Message::offset(msg),
            #[cfg(test)]
            MessageView::Parts(parts) => parts.offset,
        }
    }

    /// Raw key bytes.
    pub fn key(&self) -> Option<&[u8]> {
        match &self.view {
            MessageView::Broker(msg) => rdkafka::message::Message::key(msg),
            #[cfg(test)]
            MessageView::Parts(parts) => parts.key,
        }
    }

    /// Raw value bytes.
    pub fn value(&self) -> Option<&[u8]> {
        match &self.view {
            MessageView::Broker(msg) => rdkafka::message::Message::payload(msg),
            #[cfg(test)]
            MessageView::Parts(parts) => parts.value,
        }
    }

    /// Timestamp in milliseconds, or `0` when unavailable.
    pub fn timestamp_ms(&self) -> i64 {
        match &self.view {
            MessageView::Broker(msg) => rdkafka::message::Message::timestamp(msg)
                .to_millis()
                .unwrap_or(0),
            #[cfg(test)]
            MessageView::Parts(parts) => parts.timestamp_ms,
        }
    }

    /// Headers as `(key, value)` pairs. Missing values are empty slices.
    pub fn headers(&self) -> Vec<(&str, Option<&[u8]>)> {
        let msg = match &self.view {
            MessageView::Broker(msg) => msg,
            #[cfg(test)]
            MessageView::Parts(_) => return Vec::new(),
        };
        let Some(headers) = rdkafka::message::Message::headers(msg) else {
            return Vec::new();
        };
        use rdkafka::message::Headers;
        let mut out = Vec::with_capacity(headers.count());
        for i in 0..headers.count() {
            let h = headers.get(i);
            out.push((h.key, h.value));
        }
        out
    }
}

/// A name, create-time config, and codec pair. Defaults: key [`Codec::Bytes`], value [`Codec::Json`].
#[derive(Debug, Clone, PartialEq)]
pub struct Topic {
    /// Topic name.
    pub name: TopicName,
    /// Create-time config.
    pub create: TopicConfig,
    /// Key codec.
    pub key: Codec,
    /// Value codec.
    pub value: Codec,
}

impl Topic {
    /// `name` with default codecs and [`TopicConfig::default`].
    pub fn new(name: TopicName) -> Self {
        Self {
            name,
            create: TopicConfig::default(),
            key: Codec::Bytes,
            value: Codec::Json,
        }
    }

    /// Set create-time config.
    #[must_use]
    pub fn with_create(mut self, create: TopicConfig) -> Self {
        self.create = create;
        self
    }

    /// Set key codec.
    #[must_use]
    pub fn with_key(mut self, key: Codec) -> Self {
        self.key = key;
        self
    }

    /// Set value codec.
    #[must_use]
    pub fn with_value(mut self, value: Codec) -> Self {
        self.value = value;
        self
    }

    /// Encode `key` / `value` with this topic's codecs.
    ///
    /// `key` `None` is an absent Kafka key (not an empty key). Empty
    /// [`Payload::Bytes`] / [`Payload::Str`] is a present zero-length key.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Serialize`] on codec mismatch or encode failure.
    pub fn serialize(
        &self,
        key: Option<&Payload>,
        value: &Payload,
    ) -> Result<SerializedMessage, KafkaError> {
        Ok(SerializedMessage {
            key: match key {
                Some(k) => Some(Bytes::from(encode(self.key, k)?)),
                None => None,
            },
            value: Some(Bytes::from(encode(self.value, value)?)),
        })
    }

    /// Decode `raw` with this topic's codecs.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::Deserialize`] with topic/partition/offset on failure.
    pub fn deserialize(&self, raw: &RawMessage<'_>) -> Result<ConsumedMessage, KafkaError> {
        match self.decode_message(raw) {
            Ok(msg) => Ok(msg),
            Err(KafkaError::Deserialize {
                topic,
                partition,
                offset,
                reason,
                ..
            }) => Err(KafkaError::Deserialize {
                topic,
                partition,
                offset,
                reason,
                raw: Some(Box::new(RawBytes {
                    key: raw.key().map(<[u8]>::to_vec),
                    value: raw.value().map(<[u8]>::to_vec),
                    timestamp_ms: raw.timestamp_ms(),
                })),
            }),
            Err(err) => Err(err),
        }
    }

    fn decode_message(&self, raw: &RawMessage<'_>) -> Result<ConsumedMessage, KafkaError> {
        let topic = TopicName::new(raw.topic());
        let partition = raw.partition();
        let offset = raw.offset();
        let key = match raw.key() {
            None => None,
            Some(bytes) => Some(decode(
                self.key,
                bytes,
                topic.clone(),
                partition.id(),
                offset,
            )?),
        };
        let value = match raw.value() {
            None => None,
            Some(bytes) => Some(decode(
                self.value,
                bytes,
                topic.clone(),
                partition.id(),
                offset,
            )?),
        };
        let headers = raw
            .headers()
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.unwrap_or(&[]).to_vec()))
            .collect();
        Ok(ConsumedMessage {
            topic,
            partition,
            offset,
            key,
            value,
            timestamp_ms: raw.timestamp_ms(),
            headers,
        })
    }
}

fn encode(expected: Codec, payload: &Payload) -> Result<Vec<u8>, KafkaError> {
    if payload.codec() != expected {
        return Err(KafkaError::serialize(format!(
            "codec mismatch: topic {expected:?}, payload {:?}",
            payload.codec()
        )));
    }
    match payload {
        Payload::Bytes(b) => Ok(b.clone()),
        Payload::Str(s) => Ok(s.as_bytes().to_vec()),
        Payload::Int(i) => Ok(i.to_be_bytes().to_vec()),
        Payload::Double(d) => Ok(d.to_be_bytes().to_vec()),
        Payload::Json(v) => serde_json::to_vec(v).map_err(|e| KafkaError::serialize(e.to_string())),
    }
}

fn decode(
    codec: Codec,
    bytes: &[u8],
    topic: TopicName,
    partition: i32,
    offset: i64,
) -> Result<Payload, KafkaError> {
    let fail = |reason: String| KafkaError::deserialize(topic.clone(), partition, offset, reason);
    match codec {
        Codec::Bytes => Ok(Payload::Bytes(bytes.to_vec())),
        Codec::Str => std::str::from_utf8(bytes)
            .map(|s| Payload::Str(s.to_string()))
            .map_err(|e| fail(e.to_string())),
        Codec::Int => {
            let arr: [u8; 4] = bytes
                .try_into()
                .map_err(|_| fail("int payload is not 4 bytes".into()))?;
            Ok(Payload::Int(i32::from_be_bytes(arr)))
        }
        Codec::Double => {
            let arr: [u8; 8] = bytes
                .try_into()
                .map_err(|_| fail("double payload is not 8 bytes".into()))?;
            Ok(Payload::Double(f64::from_be_bytes(arr)))
        }
        Codec::Json => serde_json::from_slice(bytes)
            .map(Payload::Json)
            .map_err(|e| fail(e.to_string())),
    }
}

/// Task-local topic declarations. No lock.
#[derive(Debug, Default)]
pub struct TopicRegistry {
    topics: BTreeMap<TopicName, Topic>,
}

impl TopicRegistry {
    /// Empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Idempotent by name. A second registration with a different [`Topic`] is Permanent.
    ///
    /// # Errors
    ///
    /// Returns [`KafkaError::TopicConfigConflict`] when the name is already
    /// registered with a different declaration.
    pub fn register(&mut self, topic: Topic) -> Result<(), KafkaError> {
        match self.topics.get(&topic.name) {
            Some(existing) if existing != &topic => {
                Err(KafkaError::topic_config_conflict(topic.name))
            }
            Some(_) => Ok(()),
            None => {
                self.topics.insert(topic.name.clone(), topic);
                Ok(())
            }
        }
    }

    /// Declared topic `name`, if any.
    pub fn get(&self, name: &TopicName) -> Option<&Topic> {
        self.topics.get(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retry::RetryHint;

    fn topic_codecs(key: Codec, value: Codec) -> Topic {
        Topic::new(TopicName::new("t"))
            .with_key(key)
            .with_value(value)
    }

    fn round_trip(topic: &Topic, key: &Payload, value: &Payload) -> (Payload, Payload) {
        let ser = topic.serialize(Some(key), value).expect("serialize");
        let key_out = decode(
            topic.key,
            ser.key.as_ref().expect("key"),
            topic.name.clone(),
            0,
            0,
        )
        .expect("key decode");
        let value_out = decode(
            topic.value,
            ser.value.as_ref().expect("value"),
            topic.name.clone(),
            0,
            0,
        )
        .expect("value decode");
        (key_out, value_out)
    }

    #[test]
    fn stored_payload_keeps_each_payload_variant() {
        use crate::write::StoredPayload;

        let json = serde_json::json!({"a": 1});
        assert_eq!(
            StoredPayload::from(Payload::Json(json.clone())),
            StoredPayload::Json(json.to_string())
        );
        assert_eq!(StoredPayload::from(Payload::Int(3)), StoredPayload::Int(3));
        assert_eq!(
            StoredPayload::from(Payload::Str("x".into())),
            StoredPayload::Str("x".into())
        );
        assert_eq!(
            StoredPayload::from(Payload::Bytes(vec![1])),
            StoredPayload::Bytes(vec![1])
        );
        assert_eq!(
            StoredPayload::from(Payload::Double(1.5)),
            StoredPayload::Double(1.5)
        );
    }

    #[test]
    fn absent_key_is_none_not_empty_bytes() {
        let topic = topic_codecs(Codec::Str, Codec::Json);
        let ser = topic
            .serialize(None, &Payload::Json(serde_json::json!({})))
            .expect("serialize");
        assert!(ser.key.is_none());
        let empty_str = topic
            .serialize(
                Some(&Payload::Str(String::new())),
                &Payload::Json(serde_json::json!({})),
            )
            .expect("empty str key");
        assert_eq!(empty_str.key.as_deref(), Some(&b""[..]));

        let bytes_topic = topic_codecs(Codec::Bytes, Codec::Json);
        let empty_bytes = bytes_topic
            .serialize(
                Some(&Payload::Bytes(Vec::new())),
                &Payload::Json(serde_json::json!({})),
            )
            .expect("empty bytes key");
        assert_eq!(empty_bytes.key.as_deref(), Some(&b""[..]));
    }

    #[test]
    fn json_encodes_to_bytes_not_str() {
        let topic = topic_codecs(Codec::Bytes, Codec::Json);
        let value = Payload::json(&serde_json::json!({"a": 1})).expect("json");
        let ser = topic
            .serialize(Some(&Payload::Bytes(b"k".to_vec())), &value)
            .expect("serialize");
        let bytes = ser.value.expect("value");
        assert_eq!(&bytes[..], br#"{"a":1}"#);
    }

    #[test]
    fn int_and_double_java_big_endian_goldens() {
        let topic = topic_codecs(Codec::Int, Codec::Double);
        let ser = topic
            .serialize(Some(&Payload::Int(1)), &Payload::Double(1.0))
            .expect("serialize");
        assert_eq!(&ser.key.expect("key")[..], &[0, 0, 0, 1]);
        assert_eq!(&ser.value.expect("value")[..], &1.0_f64.to_be_bytes()[..]);
        let ser_neg = topic
            .serialize(Some(&Payload::Int(-1)), &Payload::Double(-2.0))
            .expect("serialize neg");
        assert_eq!(&ser_neg.key.expect("key")[..], &[255, 255, 255, 255]);
    }

    #[test]
    fn codec_round_trips() {
        let cases: Vec<(Codec, Payload)> = vec![
            (Codec::Bytes, Payload::Bytes(b"raw".to_vec())),
            (Codec::Str, Payload::Str("hi".into())),
            (Codec::Int, Payload::Int(42)),
            (Codec::Double, Payload::Double(std::f64::consts::PI)),
            (
                Codec::Json,
                Payload::Json(serde_json::json!({"n": 1, "s": "x"})),
            ),
        ];
        for (codec, payload) in cases {
            let topic = topic_codecs(codec, codec);
            let (k, v) = round_trip(&topic, &payload, &payload);
            assert_eq!(k, payload, "key {codec:?}");
            assert_eq!(v, payload, "value {codec:?}");
        }
    }

    #[test]
    fn codec_mismatch_is_serialize() {
        let topic = topic_codecs(Codec::Bytes, Codec::Json);
        let err = topic
            .serialize(
                Some(&Payload::Int(1)),
                &Payload::Json(serde_json::json!({})),
            )
            .expect_err("mismatch");
        assert!(matches!(err, KafkaError::Serialize { .. }));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
    }

    #[test]
    fn int_wrong_width_is_deserialize() {
        let err = decode(Codec::Int, &[1, 2], TopicName::new("t"), 4, 9).expect_err("width");
        match err {
            KafkaError::Deserialize {
                topic,
                partition,
                offset,
                raw,
                ..
            } => {
                assert_eq!(topic.as_str(), "t");
                assert_eq!(partition, 4);
                assert_eq!(offset, 9);
                assert!(raw.is_none());
            }
            other => panic!("expected Deserialize, got {other:?}"),
        }
    }

    #[test]
    fn deserialize_failure_keeps_raw_key_and_value() {
        let topic = topic_codecs(Codec::Bytes, Codec::Json);
        let raw = RawMessage::from_parts("orders", 2, 8, Some(b"k"), Some(b"not-json"), 99);
        let err = topic.deserialize(&raw).expect_err("bad json");
        match err {
            KafkaError::Deserialize { raw: Some(raw), .. } => {
                assert_eq!(raw.key.as_deref(), Some(&b"k"[..]));
                assert_eq!(raw.value.as_deref(), Some(&b"not-json"[..]));
                assert_eq!(raw.timestamp_ms, 99);
            }
            other => panic!("expected raw envelope, got {other:?}"),
        }
    }

    #[test]
    fn register_conflict_is_permanent() {
        let mut reg = TopicRegistry::new();
        let name = TopicName::new("acme.orders");
        reg.register(Topic::new(name.clone())).expect("first");
        let err = reg
            .register(Topic::new(name).with_value(Codec::Str))
            .expect_err("conflict");
        assert!(matches!(err, KafkaError::TopicConfigConflict { .. }));
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
    }

    #[test]
    fn register_same_declaration_is_idempotent() {
        let mut reg = TopicRegistry::new();
        let topic = Topic::new(TopicName::new("acme.orders"));
        reg.register(topic.clone()).expect("first");
        reg.register(topic).expect("second");
    }
}
