// SPDX-License-Identifier: Apache-2.0
use std::cmp::Ordering;
use std::num::NonZeroU32;

use bytes::{BufMut, Bytes, BytesMut};

use crate::LogError;

/// Longest allowed position part: the u16 length prefix of the framing.
pub const MAX_PART_LEN: usize = u16::MAX as usize;

const POSITION_FRAME_VERSION: u8 = 0x01;
const PART_LEN_PREFIX_BYTES: usize = 2;
const PART_COUNT: usize = 3;

/// Opaque stream name minted by provisioning; callers never parse it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct StreamId(String);

impl StreamId {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Partition(u32);

impl Partition {
    pub fn new(index: u32) -> Self {
        Self(index)
    }

    pub fn index(self) -> u32 {
        self.0
    }
}

/// Advisory progress label; trim never reads it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ConsumerId(String);

impl ConsumerId {
    pub fn new(label: impl Into<String>) -> Self {
        Self(label.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Three opaque parts: stream instance, ordinal, lineage.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Position {
    instance: Bytes,
    ordinal: Bytes,
    lineage: Bytes,
}

impl Position {
    /// Adapters only. A part longer than [`MAX_PART_LEN`] is `InvalidPosition`.
    pub fn new(instance: Bytes, ordinal: Bytes, lineage: Bytes) -> Result<Self, LogError> {
        if [&instance, &ordinal, &lineage]
            .iter()
            .any(|part| part.len() > MAX_PART_LEN)
        {
            return Err(LogError::InvalidPosition);
        }
        Ok(Self {
            instance,
            ordinal,
            lineage,
        })
    }

    /// Ordinal order within one instance; another instance is `ForeignPosition`, never byte order.
    pub fn compare(&self, other: &Position) -> Result<Ordering, LogError> {
        if !self.same_instance(other) {
            return Err(LogError::ForeignPosition);
        }
        Ok(self.ordinal.cmp(&other.ordinal))
    }

    pub fn same_instance(&self, other: &Position) -> bool {
        self.instance == other.instance
    }

    /// Adapters only: the stream instance part, to refuse another instance's position.
    pub fn instance(&self) -> &[u8] {
        &self.instance
    }

    /// Adapters only: the ordinal part, to decode the adapter's own ordinal.
    pub fn ordinal(&self) -> &[u8] {
        &self.ordinal
    }

    /// Version byte, then three parts each prefixed by a u16 big-endian length.
    pub fn to_bytes(&self) -> Bytes {
        let parts = [&self.instance, &self.ordinal, &self.lineage];
        let payload_len: usize = parts.iter().map(|part| part.len()).sum();
        let mut frame =
            BytesMut::with_capacity(1 + PART_COUNT * PART_LEN_PREFIX_BYTES + payload_len);
        frame.put_u8(POSITION_FRAME_VERSION);
        for part in parts {
            // `new` bounded every part by MAX_PART_LEN.
            frame.put_u16(part.len() as u16);
            frame.put_slice(part);
        }
        frame.freeze()
    }

    /// Instance and ordinal, never lineage: the `to_bytes` frame with an empty lineage.
    pub fn identity(&self) -> Bytes {
        Self {
            instance: self.instance.clone(),
            ordinal: self.ordinal.clone(),
            lineage: Bytes::new(),
        }
        .to_bytes()
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, LogError> {
        let (&version, mut rest) = bytes.split_first().ok_or(LogError::InvalidPosition)?;
        if version != POSITION_FRAME_VERSION {
            return Err(LogError::InvalidPosition);
        }
        let mut parts = [Bytes::new(), Bytes::new(), Bytes::new()];
        for part in &mut parts {
            let (prefix, after_prefix) = rest
                .split_first_chunk::<PART_LEN_PREFIX_BYTES>()
                .ok_or(LogError::InvalidPosition)?;
            let part_len = usize::from(u16::from_be_bytes(*prefix));
            let (body, after_body) = after_prefix
                .split_at_checked(part_len)
                .ok_or(LogError::InvalidPosition)?;
            *part = Bytes::copy_from_slice(body);
            rest = after_body;
        }
        if !rest.is_empty() {
            return Err(LogError::InvalidPosition);
        }
        let [instance, ordinal, lineage] = parts;
        Ok(Self {
            instance,
            ordinal,
            lineage,
        })
    }
}

/// `value: None` is a tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub key: Bytes,
    pub value: Option<Bytes>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Appended {
    pub partition: Partition,
    pub position: Position,
    /// Boundary just after the record.
    pub next: Position,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub partition: Partition,
    pub position: Position,
    pub next: Position,
    pub key: Bytes,
    pub value: Option<Bytes>,
}

/// What the controller asks of a new stream. `partitions` is an upper bound.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StreamSpec {
    pub partitions: NonZeroU32,
    pub max_record_bytes: NonZeroU32,
}

/// What a stream holds. `partitions` lists them in index order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamInfo {
    pub partitions: Vec<Partition>,
}

/// Named `ReadFrom` so a glob import does not shadow `std::convert::From`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadFrom {
    Start,
    End,
    /// Holds a boundary.
    At(Position),
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn part(len: usize) -> Bytes {
        Bytes::from(vec![7u8; len])
    }

    fn position(instance: &[u8], ordinal: &[u8], lineage: &[u8]) -> Position {
        Position::new(
            Bytes::copy_from_slice(instance),
            Bytes::copy_from_slice(ordinal),
            Bytes::copy_from_slice(lineage),
        )
        .unwrap()
    }

    proptest! {
        #[test]
        fn position_round_trips_through_bytes(
            instance in proptest::collection::vec(any::<u8>(), 0..64),
            ordinal in proptest::collection::vec(any::<u8>(), 0..64),
            lineage in proptest::collection::vec(any::<u8>(), 0..64),
        ) {
            let original = position(&instance, &ordinal, &lineage);
            prop_assert_eq!(Position::from_bytes(&original.to_bytes()).unwrap(), original);
        }
    }

    #[test]
    fn max_len_part_is_accepted_and_round_trips() {
        let longest =
            Position::new(part(MAX_PART_LEN), part(MAX_PART_LEN), part(MAX_PART_LEN)).unwrap();
        assert_eq!(Position::from_bytes(&longest.to_bytes()).unwrap(), longest);
    }

    #[test]
    fn part_one_byte_over_max_is_invalid_position() {
        for oversized in 0..PART_COUNT {
            let mut parts = [part(1), part(1), part(1)];
            parts[oversized] = part(MAX_PART_LEN + 1);
            let [instance, ordinal, lineage] = parts;
            assert_eq!(
                Position::new(instance, ordinal, lineage),
                Err(LogError::InvalidPosition)
            );
        }
    }

    #[test]
    fn from_bytes_refuses_malformed_frames() {
        let frame = position(b"i", b"o", b"l").to_bytes().to_vec();

        let mut trailing = frame.clone();
        trailing.push(0);
        let mut wrong_version = frame.clone();
        wrong_version[0] = 0x02;
        let mut length_past_input = frame.clone();
        length_past_input[2] = 9;
        let truncated = &frame[..frame.len() - 1];

        for bad in [
            &trailing[..],
            &wrong_version,
            &length_past_input,
            truncated,
            &[],
        ] {
            assert_eq!(Position::from_bytes(bad), Err(LogError::InvalidPosition));
        }
    }

    #[test]
    fn identity_ignores_lineage_and_keeps_instance_and_ordinal() {
        let base = position(b"inst", &[0, 0, 0, 1], b"lineage-a");
        let other_lineage = position(b"inst", &[0, 0, 0, 1], b"lineage-b");
        let other_ordinal = position(b"inst", &[0, 0, 0, 2], b"lineage-a");
        let other_instance = position(b"other", &[0, 0, 0, 1], b"lineage-a");
        assert_eq!(base.identity(), other_lineage.identity());
        assert_ne!(base.identity(), other_ordinal.identity());
        assert_ne!(base.identity(), other_instance.identity());
    }

    #[test]
    fn same_instance_orders_by_ordinal_bytes() {
        let low = position(b"inst", &[0, 0, 0, 1], b"");
        let high = position(b"inst", &[0, 0, 0, 2], b"");
        assert_eq!(low.compare(&high), Ok(Ordering::Less));
        assert_eq!(high.compare(&low), Ok(Ordering::Greater));
        assert_eq!(low.compare(&low.clone()), Ok(Ordering::Equal));
    }

    #[test]
    fn other_instance_is_foreign_even_when_ordinal_bytes_would_order() {
        let here = position(b"inst-a", &[0, 0, 0, 1], b"");
        let there = position(b"inst-b", &[0, 0, 0, 2], b"");
        assert_eq!(here.compare(&there), Err(LogError::ForeignPosition));
        assert!(!here.same_instance(&there));
    }
}
