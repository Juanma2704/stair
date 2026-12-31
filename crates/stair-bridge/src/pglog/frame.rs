// SPDX-License-Identifier: Apache-2.0
//! Entry payload: the records of one append call (program § 2).
//!
//! `count: u32`, then per record `key_len: u32`, key, a value tag (`0` tombstone,
//! `1` value), and for a value `value_len: u32` and the value. Big-endian.
//! The key and value bytes are the U-1 bytes, unchanged.

use bytes::{BufMut, Bytes, BytesMut};
use stair_log::LogRecord;

const TOMBSTONE: u8 = 0;
const VALUE: u8 = 1;
const LEN_BYTES: usize = size_of::<u32>();

/// The payload is not a frame this module wrote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct BadFrame;

/// Frames `records` into one payload. A part over `u32::MAX` bytes cannot occur:
/// the caller refuses records over `MAX_RECORD_BYTES` first.
pub(super) fn encode(records: &[LogRecord]) -> Bytes {
    let body: usize = records
        .iter()
        .map(|r| 2 * LEN_BYTES + 1 + r.key.len() + r.value.as_ref().map_or(0, Bytes::len))
        .sum();
    let mut frame = BytesMut::with_capacity(LEN_BYTES + body);
    frame.put_u32(records.len() as u32);
    for record in records {
        frame.put_u32(record.key.len() as u32);
        frame.put_slice(&record.key);
        match &record.value {
            None => frame.put_u8(TOMBSTONE),
            Some(value) => {
                frame.put_u8(VALUE);
                frame.put_u32(value.len() as u32);
                frame.put_slice(value);
            }
        }
    }
    frame.freeze()
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], BadFrame> {
        let (head, rest) = self.0.split_at_checked(len).ok_or(BadFrame)?;
        self.0 = rest;
        Ok(head)
    }

    fn u32(&mut self) -> Result<usize, BadFrame> {
        let raw: [u8; LEN_BYTES] = self.take(LEN_BYTES)?.try_into().map_err(|_| BadFrame)?;
        Ok(u32::from_be_bytes(raw) as usize)
    }
}

/// Records of one frame. Truncated input and trailing bytes are refused.
pub(super) fn decode(frame: &[u8]) -> Result<Vec<LogRecord>, BadFrame> {
    let mut cursor = Cursor(frame);
    let count = cursor.u32()?;
    // Each record is at least key_len + tag; a count the input cannot hold is refused before allocating.
    if count > frame.len() / (LEN_BYTES + 1) {
        return Err(BadFrame);
    }
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let key_len = cursor.u32()?;
        let key = Bytes::copy_from_slice(cursor.take(key_len)?);
        let value = match cursor.take(1)?[0] {
            TOMBSTONE => None,
            VALUE => {
                let value_len = cursor.u32()?;
                Some(Bytes::copy_from_slice(cursor.take(value_len)?))
            }
            _ => return Err(BadFrame),
        };
        records.push(LogRecord { key, value });
    }
    if cursor.0.is_empty() {
        Ok(records)
    } else {
        Err(BadFrame)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn record(key: &[u8], value: Option<&[u8]>) -> LogRecord {
        LogRecord {
            key: Bytes::copy_from_slice(key),
            value: value.map(Bytes::copy_from_slice),
        }
    }

    proptest! {
        #[test]
        fn pglog_frame_round_trips(
            parts in proptest::collection::vec(
                (
                    proptest::collection::vec(any::<u8>(), 0..32),
                    proptest::option::of(proptest::collection::vec(any::<u8>(), 0..64)),
                ),
                0..8,
            )
        ) {
            let records: Vec<LogRecord> = parts
                .iter()
                .map(|(key, value)| record(key, value.as_deref()))
                .collect();
            prop_assert_eq!(decode(&encode(&records)), Ok(records));
        }
    }

    #[test]
    fn pglog_frame_tombstone_and_empty_value_differ() {
        let records = vec![record(b"k", None), record(b"k", Some(b""))];
        let decoded = decode(&encode(&records)).expect("decode");
        assert_eq!(decoded[0].value, None);
        assert_eq!(decoded[1].value, Some(Bytes::new()));
    }

    #[test]
    fn pglog_frame_refuses_every_truncation() {
        let frame = encode(&[record(b"key", Some(b"value")), record(b"k2", None)]);
        for cut in 0..frame.len() {
            assert_eq!(decode(&frame[..cut]), Err(BadFrame), "cut at {cut}");
        }
        assert!(decode(&frame).is_ok());
    }

    #[test]
    fn pglog_frame_refuses_trailing_bytes_and_unknown_tags() {
        let mut frame = encode(&[record(b"k", Some(b"v"))]).to_vec();
        frame.push(0);
        assert_eq!(decode(&frame), Err(BadFrame));
        let mut bad_tag = encode(&[record(b"k", None)]).to_vec();
        let tag_at = bad_tag.len() - 1;
        bad_tag[tag_at] = 9;
        assert_eq!(decode(&bad_tag), Err(BadFrame));
    }

    #[test]
    fn pglog_frame_refuses_a_count_the_input_cannot_hold() {
        assert_eq!(decode(&u32::MAX.to_be_bytes()), Err(BadFrame));
    }
}
