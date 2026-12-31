// SPDX-License-Identifier: Apache-2.0
//! Kafka offset to `stair-log` position parts (PD7, D-LT5).

use bytes::Bytes;
use stair_log::{LogError, Position};

use super::super::error::KafkaError;

const ORDINAL_LEN: usize = size_of::<u64>();

/// Offset as `u64` 8-byte big-endian. A negative offset is not a position.
pub(crate) fn encode_ordinal(offset: i64) -> Result<[u8; ORDINAL_LEN], LogError> {
    u64::try_from(offset)
        .map(u64::to_be_bytes)
        .map_err(|_| LogError::InvalidPosition)
}

/// Ordinal of the boundary after `offset`. This is the only place `+ 1` happens.
pub(crate) fn next_ordinal(offset: i64) -> Result<[u8; ORDINAL_LEN], LogError> {
    offset
        .checked_add(1)
        .ok_or(LogError::InvalidPosition)
        .and_then(encode_ordinal)
}

/// Exactly 8 big-endian bytes holding a non-negative offset.
pub(crate) fn decode_ordinal(ordinal: &[u8]) -> Result<i64, LogError> {
    let raw: [u8; ORDINAL_LEN] = ordinal.try_into().map_err(|_| LogError::InvalidPosition)?;
    i64::try_from(u64::from_be_bytes(raw)).map_err(|_| LogError::InvalidPosition)
}

/// The offset a boundary of `instance` names. Another instance is
/// `ForeignPosition`; byte order never resolves it (LT-L7).
pub(crate) fn boundary_offset(instance: &[u8], boundary: &Position) -> Result<i64, LogError> {
    if boundary.instance() != instance {
        return Err(LogError::ForeignPosition);
    }
    decode_ordinal(boundary.ordinal())
}

/// A Stage 1 position: instance, 8-byte ordinal, empty lineage (S-LT8 not run).
pub(crate) fn position_at(
    instance: &Bytes,
    ordinal: [u8; ORDINAL_LEN],
) -> Result<Position, LogError> {
    Position::new(
        instance.clone(),
        Bytes::copy_from_slice(&ordinal),
        Bytes::new(),
    )
}

/// `cluster_id ‖ 0x00 ‖ suffix`.
pub(crate) fn instance_bytes(cluster_id: &str, suffix: &str) -> Bytes {
    let mut instance = Vec::with_capacity(cluster_id.len() + 1 + suffix.len());
    instance.extend_from_slice(cluster_id.as_bytes());
    instance.push(0);
    instance.extend_from_slice(suffix.as_bytes());
    Bytes::from(instance)
}

/// `None` and an empty id are errors: no empty-prefix fallback (D-LT5).
pub(crate) fn require_cluster_id(cluster_id: Option<String>) -> Result<String, KafkaError> {
    cluster_id
        .filter(|id| !id.is_empty())
        .ok_or_else(|| KafkaError::config("cluster_id"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordinal_round_trips_edges() {
        for offset in [0, 1, 255, 256, i64::MAX] {
            let bytes = encode_ordinal(offset).expect("encode");
            assert_eq!(bytes.len(), 8);
            assert_eq!(decode_ordinal(&bytes), Ok(offset));
        }
        assert_eq!(encode_ordinal(1), Ok([0, 0, 0, 0, 0, 0, 0, 1]));
    }

    #[test]
    fn ordinal_byte_order_is_numeric_order() {
        let encoded: Vec<_> = [0, 1, 255, 256]
            .into_iter()
            .map(|offset| encode_ordinal(offset).expect("encode"))
            .collect();
        assert!(encoded.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn next_is_offset_plus_one() {
        assert_eq!(next_ordinal(0), encode_ordinal(1));
        assert_eq!(next_ordinal(255), encode_ordinal(256));
        assert_eq!(next_ordinal(i64::MAX), Err(LogError::InvalidPosition));
    }

    #[test]
    fn negative_offset_is_invalid() {
        assert_eq!(encode_ordinal(-1), Err(LogError::InvalidPosition));
    }

    #[test]
    fn wrong_width_or_out_of_range_ordinal_is_invalid() {
        for bytes in [&[0u8; 7][..], &[0u8; 9][..], &[][..], &[0xff; 8][..]] {
            assert_eq!(decode_ordinal(bytes), Err(LogError::InvalidPosition));
        }
    }

    #[test]
    fn boundary_offset_refuses_another_instance_and_bad_ordinals() {
        let mine = instance_bytes("c1", "ab");
        let ours = position_at(&mine, 41u64.to_be_bytes()).expect("position");
        assert_eq!(boundary_offset(&mine, &ours), Ok(41));
        let theirs =
            position_at(&instance_bytes("c2", "ab"), 41u64.to_be_bytes()).expect("position");
        assert_eq!(
            boundary_offset(&mine, &theirs),
            Err(LogError::ForeignPosition)
        );
        let short = Position::new(mine.clone(), Bytes::from_static(&[0; 7]), Bytes::new())
            .expect("position");
        assert_eq!(
            boundary_offset(&mine, &short),
            Err(LogError::InvalidPosition)
        );
    }

    #[test]
    fn instance_is_cluster_nul_suffix() {
        assert_eq!(&instance_bytes("c1", "ab")[..], b"c1\0ab");
    }

    #[test]
    fn cluster_id_must_be_present_and_non_empty() {
        for missing in [None, Some(String::new())] {
            let err = require_cluster_id(missing).expect_err("missing");
            assert!(matches!(err, KafkaError::Config { field } if field == "cluster_id"));
        }
        assert_eq!(require_cluster_id(Some("c1".into())).expect("ok"), "c1");
    }
}
