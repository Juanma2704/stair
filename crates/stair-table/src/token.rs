// SPDX-License-Identifier: Apache-2.0
use std::cmp::Ordering;
use std::collections::HashMap;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use prost::Message;
use stair_log::{Partition, Position, StreamId};

use crate::error::TableError;
use crate::model::{PhysicalTableId, SnapshotRef};

const FORMAT_1: u8 = 0x01;
// shortcut: unmeasured (Q91), replace when Q91 sets the cap
pub const MAX_TOKEN_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogFormat(&'static str);

impl LogFormat {
    pub const KAFKA_1: Self = Self("kafka/1");
    pub const PG_1: Self = Self("pg/1");
    pub const MEM_1: Self = Self("mem/1");

    pub fn as_str(self) -> &'static str {
        self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PositionToken {
    table: PhysicalTableId,
    log: LogFormat,
    snapshot: Option<SnapshotRef>,
    positions: HashMap<(StreamId, Partition), Position>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct TokenBody {
    #[prost(string, tag = "1")]
    table: String,
    #[prost(string, tag = "2")]
    log: String,
    #[prost(string, optional, tag = "3")]
    snapshot: Option<String>,
    #[prost(message, repeated, tag = "4")]
    entries: Vec<TokenEntry>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct TokenEntry {
    #[prost(string, tag = "1")]
    stream: String,
    #[prost(uint32, tag = "2")]
    partition: u32,
    #[prost(bytes = "vec", tag = "3")]
    position: Vec<u8>,
}

impl PositionToken {
    pub fn decode(
        text: &str,
        expected: &PhysicalTableId,
        log: &LogFormat,
    ) -> Result<Self, TableError> {
        if text.len() > MAX_TOKEN_BYTES {
            return Err(TableError::StaleToken);
        }
        let bytes = URL_SAFE_NO_PAD
            .decode(text.as_bytes())
            .map_err(|_| TableError::StaleToken)?;
        let (first, rest) = bytes.split_first().ok_or(TableError::StaleToken)?;
        if *first != FORMAT_1 {
            return Err(TableError::StaleToken);
        }
        let body = TokenBody::decode(rest).map_err(|_| TableError::StaleToken)?;
        if body.table != expected.as_str() || body.log != log.as_str() || body.snapshot.is_some() {
            return Err(TableError::StaleToken);
        }
        let mut positions = HashMap::with_capacity(body.entries.len());
        for entry in body.entries {
            let position =
                Position::from_bytes(&entry.position).map_err(|_| TableError::StaleToken)?;
            positions.insert(
                (StreamId::new(entry.stream), Partition::new(entry.partition)),
                position,
            );
        }
        Ok(Self {
            table: expected.clone(),
            log: *log,
            snapshot: None,
            positions,
        })
    }

    pub fn encode(&self) -> String {
        let mut entries: Vec<TokenEntry> = self
            .positions
            .iter()
            .map(|((stream, partition), position)| TokenEntry {
                stream: stream.as_str().to_owned(),
                partition: partition.index(),
                position: position.to_bytes().to_vec(),
            })
            .collect();
        entries.sort_by(|a, b| a.stream.cmp(&b.stream).then(a.partition.cmp(&b.partition)));
        let body = TokenBody {
            table: self.table.as_str().to_owned(),
            log: self.log.as_str().to_owned(),
            snapshot: None,
            entries,
        };
        let mut bytes = Vec::with_capacity(1 + body.encoded_len());
        bytes.push(FORMAT_1);
        body.encode(&mut bytes)
            .expect("token body fits in a growing vec");
        URL_SAFE_NO_PAD.encode(bytes)
    }

    pub fn for_table(table: PhysicalTableId, log: LogFormat) -> Self {
        Self {
            table,
            log,
            snapshot: None,
            positions: HashMap::new(),
        }
    }

    pub fn merge(self, other: &PositionToken) -> Result<Self, TableError> {
        if self.table != other.table || self.log != other.log {
            return Err(TableError::StaleToken);
        }
        let mut merged = self;
        for ((stream, partition), position) in &other.positions {
            merged.raise(stream, *partition, position.clone())?;
        }
        Ok(merged)
    }

    pub fn raise(
        &mut self,
        stream: &StreamId,
        partition: Partition,
        at: Position,
    ) -> Result<(), TableError> {
        let key = (stream.clone(), partition);
        match self.positions.get(&key) {
            None => {
                self.positions.insert(key, at);
                Ok(())
            }
            Some(current) => match Position::compare(current, &at) {
                Ok(Ordering::Less) => {
                    self.positions.insert(key, at);
                    Ok(())
                }
                Ok(Ordering::Equal | Ordering::Greater) => Ok(()),
                Err(_) => Err(TableError::StaleToken),
            },
        }
    }

    pub fn entries(&self) -> impl Iterator<Item = (&StreamId, Partition, &Position)> {
        self.positions
            .iter()
            .map(|((stream, partition), position)| (stream, *partition, position))
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use bytes::Bytes;
    use prost::Message;
    use stair_log::{LogAppend, LogRecord, MemLog, Partition, Position, StreamId};

    use super::*;
    use crate::model::PhysicalTableId;

    fn table() -> PhysicalTableId {
        PhysicalTableId::new("t1")
    }

    async fn append_next(log: &MemLog, stream: &StreamId) -> (Partition, Position, Position) {
        let results = log
            .append(
                stream,
                &[LogRecord {
                    key: Bytes::from_static(b"k"),
                    value: Some(Bytes::from_static(b"v")),
                }],
            )
            .await;
        let appended = results[0].as_ref().expect("append");
        (
            appended.partition,
            appended.position.clone(),
            appended.next.clone(),
        )
    }

    fn encode_raw(first: u8, body: &TokenBody) -> String {
        let mut bytes = Vec::new();
        bytes.push(first);
        body.encode(&mut bytes).unwrap();
        URL_SAFE_NO_PAD.encode(bytes)
    }

    #[tokio::test]
    async fn encode_then_decode_equals_and_holds_next_bytes() {
        let log = MemLog::new(1);
        let stream = log.create_stream("orders");
        let (partition, position, next) = append_next(&log, &stream).await;
        assert_ne!(position, next);

        let mut token = PositionToken::for_table(table(), LogFormat::MEM_1);
        token.raise(&stream, partition, next.clone()).unwrap();
        let text = token.encode();
        let raw = URL_SAFE_NO_PAD.decode(text.as_bytes()).unwrap();
        assert_eq!(raw[0], FORMAT_1);

        let body = TokenBody::decode(&raw[1..]).unwrap();
        assert_eq!(body.entries.len(), 1);
        assert_eq!(body.entries[0].position, next.to_bytes().to_vec());
        assert_ne!(body.entries[0].position, position.to_bytes().to_vec());

        let round = PositionToken::decode(&text, &table(), &LogFormat::MEM_1).unwrap();
        assert_eq!(round, token);
    }

    #[tokio::test]
    async fn decode_faults_are_stale_token() {
        let log = MemLog::new(1);
        let stream = log.create_stream("orders");
        let (partition, _, next) = append_next(&log, &stream).await;
        let mut token = PositionToken::for_table(table(), LogFormat::MEM_1);
        token.raise(&stream, partition, next.clone()).unwrap();
        let good = token.encode();
        assert!(PositionToken::decode(&good, &table(), &LogFormat::MEM_1).is_ok());

        let raw = URL_SAFE_NO_PAD.decode(good.as_bytes()).unwrap();
        let body = TokenBody::decode(&raw[1..]).unwrap();

        let unknown_format = encode_raw(0x02, &body);
        assert_eq!(
            PositionToken::decode(&unknown_format, &table(), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );

        let mut truncated = raw[1..].to_vec();
        truncated.pop();
        let mut bad_body = vec![FORMAT_1];
        bad_body.extend_from_slice(&truncated);
        let bad_body_text = URL_SAFE_NO_PAD.encode(bad_body);
        assert_eq!(
            PositionToken::decode(&bad_body_text, &table(), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );

        assert_eq!(
            PositionToken::decode(&good, &PhysicalTableId::new("other"), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );
        assert_eq!(
            PositionToken::decode(&good, &table(), &LogFormat::KAFKA_1),
            Err(TableError::StaleToken)
        );

        let mut bad_pos = body.clone();
        bad_pos.entries[0].position = b"nope".to_vec();
        let bad_pos_text = encode_raw(FORMAT_1, &bad_pos);
        assert_eq!(
            PositionToken::decode(&bad_pos_text, &table(), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );

        assert_eq!(
            PositionToken::decode("???", &table(), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );
    }

    #[tokio::test]
    async fn token_at_max_bytes_decodes_and_one_over_is_stale() {
        let log = MemLog::new(1);
        let stream = log.create_stream("s");
        let (partition, _, next) = append_next(&log, &stream).await;

        let mut found = None;
        for len in 1..4000 {
            let name = "a".repeat(len);
            let mut token = PositionToken::for_table(table(), LogFormat::MEM_1);
            token
                .raise(&StreamId::new(&name), partition, next.clone())
                .unwrap();
            if token.encode().len() == MAX_TOKEN_BYTES {
                found = Some(token);
                break;
            }
        }
        let token = found.expect("a stream name length encodes to MAX_TOKEN_BYTES");
        let text = token.encode();
        assert_eq!(text.len(), MAX_TOKEN_BYTES);
        assert_eq!(
            PositionToken::decode(&text, &table(), &LogFormat::MEM_1).unwrap(),
            token
        );

        let mut over = text;
        over.push('A');
        assert_eq!(over.len(), MAX_TOKEN_BYTES + 1);
        assert_eq!(
            PositionToken::decode(&over, &table(), &LogFormat::MEM_1),
            Err(TableError::StaleToken)
        );
    }

    #[tokio::test]
    async fn merge_and_raise_use_position_compare() {
        let log = MemLog::new(1);
        let stream = log.create_stream("orders");
        let (partition, _, first) = append_next(&log, &stream).await;
        let (_, _, second) = append_next(&log, &stream).await;
        assert_eq!(first.compare(&second), Ok(Ordering::Less));

        let mut low = PositionToken::for_table(table(), LogFormat::MEM_1);
        low.raise(&stream, partition, first.clone()).unwrap();
        let mut high = PositionToken::for_table(table(), LogFormat::MEM_1);
        high.raise(&stream, partition, second.clone()).unwrap();

        let merged = low.clone().merge(&high).unwrap();
        let mut expected = PositionToken::for_table(table(), LogFormat::MEM_1);
        expected.raise(&stream, partition, second.clone()).unwrap();
        assert_eq!(merged, expected);

        log.recreate(&stream);
        let (_, _, other_instance) = append_next(&log, &stream).await;
        let mut foreign = PositionToken::for_table(table(), LogFormat::MEM_1);
        foreign
            .raise(&stream, partition, other_instance.clone())
            .unwrap();
        assert_eq!(high.clone().merge(&foreign), Err(TableError::StaleToken));
        assert_eq!(
            high.raise(&stream, partition, other_instance),
            Err(TableError::StaleToken)
        );
    }
}
