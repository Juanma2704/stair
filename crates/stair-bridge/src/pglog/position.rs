// SPDX-License-Identifier: Apache-2.0
//! Sequence number and entry id to `stair-log` position parts (D-PG4, PD7).

use bytes::Bytes;
use stair_log::{LogError, Position};

const ORDINAL_LEN: usize = size_of::<u64>();
const VERSION_BYTES: usize = 1;
const LEN_PREFIX_BYTES: usize = 2;

/// Sequence number as 8 bytes big-endian. A negative number is not a position.
pub(super) fn encode_ordinal(seq: i64) -> Result<[u8; ORDINAL_LEN], LogError> {
    u64::try_from(seq)
        .map(u64::to_be_bytes)
        .map_err(|_| LogError::InvalidPosition)
}

/// Exactly 8 big-endian bytes holding a non-negative number.
pub(super) fn decode_ordinal(ordinal: &[u8]) -> Result<i64, LogError> {
    let raw: [u8; ORDINAL_LEN] = ordinal.try_into().map_err(|_| LogError::InvalidPosition)?;
    i64::try_from(u64::from_be_bytes(raw)).map_err(|_| LogError::InvalidPosition)
}

/// The boundary at sequence number `seq` of `instance`. An empty `lineage` is unchecked.
pub(super) fn position_at(
    instance: &Bytes,
    seq: i64,
    lineage: Bytes,
) -> Result<Position, LogError> {
    Position::new(
        instance.clone(),
        Bytes::copy_from_slice(&encode_ordinal(seq)?),
        lineage,
    )
}

/// The sequence number a boundary of `instance` names. Another instance is
/// `ForeignPosition`; byte order never resolves it (LT-L7).
pub(super) fn seq_of(instance: &[u8], boundary: &Position) -> Result<i64, LogError> {
    if boundary.instance() != instance {
        return Err(LogError::ForeignPosition);
    }
    decode_ordinal(boundary.ordinal())
}

/// The lineage part of a boundary. `Position` has no accessor, so it is read from its framing.
pub(super) fn lineage_of(boundary: &Position) -> Result<Bytes, LogError> {
    let frame = boundary.to_bytes();
    let mut at = VERSION_BYTES;
    let mut part = Bytes::new();
    for _ in 0..3 {
        let prefix: [u8; LEN_PREFIX_BYTES] = frame
            .get(at..at + LEN_PREFIX_BYTES)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or(LogError::InvalidPosition)?;
        at += LEN_PREFIX_BYTES;
        let len = usize::from(u16::from_be_bytes(prefix));
        part = frame.slice_ref(frame.get(at..at + len).ok_or(LogError::InvalidPosition)?);
        at += len;
    }
    Ok(part)
}

/// 32 lowercase hex characters of a 16-byte id; the S3 key form of an instance.
pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pglog_position_ordinal_is_eight_bytes_big_endian_and_orders() {
        assert_eq!(encode_ordinal(1), Ok([0, 0, 0, 0, 0, 0, 0, 1]));
        assert_eq!(encode_ordinal(256), Ok([0, 0, 0, 0, 0, 0, 1, 0]));
        for (low, high) in [(0, 1), (255, 256), (1, i64::MAX)] {
            assert!(encode_ordinal(low).unwrap() < encode_ordinal(high).unwrap());
            assert_eq!(decode_ordinal(&encode_ordinal(high).unwrap()), Ok(high));
        }
    }

    #[test]
    fn pglog_position_refuses_wrong_length_and_negative_ordinals() {
        assert_eq!(decode_ordinal(&[0; 7]), Err(LogError::InvalidPosition));
        assert_eq!(decode_ordinal(&[0; 9]), Err(LogError::InvalidPosition));
        assert_eq!(decode_ordinal(&[0xff; 8]), Err(LogError::InvalidPosition));
        assert_eq!(encode_ordinal(-1), Err(LogError::InvalidPosition));
    }

    #[test]
    fn pglog_position_another_instance_is_foreign() {
        let here = Bytes::from_static(b"instance-a");
        let boundary = position_at(&here, 3, Bytes::new()).unwrap();
        assert_eq!(seq_of(&here, &boundary), Ok(3));
        assert_eq!(
            seq_of(b"instance-b", &boundary),
            Err(LogError::ForeignPosition)
        );
    }

    #[test]
    fn pglog_position_lineage_reads_back_and_empty_is_empty() {
        let instance = Bytes::from_static(b"i");
        let with = position_at(&instance, 5, Bytes::from_static(b"entry")).unwrap();
        assert_eq!(lineage_of(&with), Ok(Bytes::from_static(b"entry")));
        let without = position_at(&instance, 0, Bytes::new()).unwrap();
        assert_eq!(lineage_of(&without), Ok(Bytes::new()));
    }

    #[test]
    fn pglog_position_hex_is_lowercase_pairs() {
        assert_eq!(hex(&[0, 15, 255]), "000fff");
    }
}
