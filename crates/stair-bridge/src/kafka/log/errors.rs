// SPDX-License-Identifier: Apache-2.0
//! librdkafka outcomes to `stair-log` errors. Pure; carries no record bytes.

use rdkafka::error::KafkaError as RdKafkaError;
use rdkafka::types::RDKafkaErrorCode;
use stair_log::{AppendError, LogError, RefusedReason};

/// What a producer attempt for one record ended with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// The broker acknowledged at `offset`. librdkafka reports `-1001` as a
    /// negative offset on an `Ok` result.
    Acked { offset: i64 },
    /// An error from `send_result` (`enqueued: false`) or from the delivery future.
    Failed {
        code: RDKafkaErrorCode,
        enqueued: bool,
    },
    /// The delivery future was dropped before it resolved.
    Canceled,
}

/// The `Delivery` for an rdkafka error. An error with no code is `Unknown`,
/// which no named table row matches.
pub(crate) fn failed_delivery(err: &RdKafkaError, enqueued: bool) -> Delivery {
    Delivery::Failed {
        code: err
            .rdkafka_error_code()
            .unwrap_or(RDKafkaErrorCode::Unknown),
        enqueued,
    }
}

/// Program § 1.4 delivery table. First match wins, top to bottom. Returns the
/// acknowledged offset on success; the caller builds the positions.
pub(crate) fn map_delivery(delivery: Delivery) -> Result<i64, AppendError> {
    use RDKafkaErrorCode as Code;
    match delivery {
        Delivery::Acked { offset } if offset >= 0 => Ok(offset),
        Delivery::Acked { .. } | Delivery::Canceled => Err(AppendError::OutcomeUnknown),
        Delivery::Failed { code, enqueued } => Err(match code {
            Code::MessageSizeTooLarge => AppendError::Refused(RefusedReason::RecordTooLarge),
            Code::InvalidRecord => AppendError::Refused(RefusedReason::InvalidRecord),
            Code::NotEnoughReplicas => AppendError::Refused(RefusedReason::NotDurable),
            // Kafka's CORRUPT_MESSAGE; rdkafka 0.37 names code 2 `InvalidMessage`.
            Code::InvalidMessage
            | Code::Fatal
            | Code::NotEnoughReplicasAfterAppend
            | Code::MessageTimedOut
            | Code::RequestTimedOut
            | Code::PurgeInflight => AppendError::OutcomeUnknown,
            Code::PurgeQueue => AppendError::Unavailable,
            _ if enqueued => AppendError::OutcomeUnknown,
            _ => AppendError::Unavailable,
        }),
    }
}

/// An rdkafka consumer error through the consume table. No code is `Unknown`.
pub(crate) fn consume_failure(err: &RdKafkaError) -> LogError {
    map_consume_error(
        err.rdkafka_error_code()
            .unwrap_or(RDKafkaErrorCode::Unknown),
    )
}

/// Program § 1.4 consume table. Both out-of-range codes are lost history.
pub(crate) fn map_consume_error(code: RDKafkaErrorCode) -> LogError {
    use RDKafkaErrorCode as Code;
    match code {
        Code::OffsetOutOfRange | Code::AutoOffsetReset => LogError::TailLost,
        Code::UnknownTopicOrPartition | Code::UnknownTopic => LogError::UnknownStream,
        Code::UnknownPartition => LogError::UnknownPartition,
        other => LogError::Unavailable(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET_VALUE: &str = "SECRET-VALUE-0042";

    fn failed(code: RDKafkaErrorCode, enqueued: bool) -> Result<i64, AppendError> {
        map_delivery(Delivery::Failed { code, enqueued })
    }

    #[test]
    fn acked_non_negative_offset_is_appended() {
        assert_eq!(map_delivery(Delivery::Acked { offset: 0 }), Ok(0));
        assert_eq!(map_delivery(Delivery::Acked { offset: 41 }), Ok(41));
    }

    #[test]
    fn negative_offsets_never_yield_a_position() {
        for offset in [-1, -1001] {
            assert_eq!(
                map_delivery(Delivery::Acked { offset }),
                Err(AppendError::OutcomeUnknown)
            );
        }
    }

    #[test]
    fn definite_refusals() {
        use RDKafkaErrorCode as Code;
        for (code, reason) in [
            (Code::MessageSizeTooLarge, RefusedReason::RecordTooLarge),
            (Code::InvalidRecord, RefusedReason::InvalidRecord),
            (Code::NotEnoughReplicas, RefusedReason::NotDurable),
        ] {
            for enqueued in [false, true] {
                assert_eq!(failed(code, enqueued), Err(AppendError::Refused(reason)));
            }
        }
    }

    #[test]
    fn corrupt_message_is_outcome_unknown_not_refused() {
        for enqueued in [false, true] {
            assert_eq!(
                failed(RDKafkaErrorCode::InvalidMessage, enqueued),
                Err(AppendError::OutcomeUnknown)
            );
        }
    }

    #[test]
    fn named_unknown_outcomes() {
        use RDKafkaErrorCode as Code;
        for code in [
            Code::Fatal,
            Code::MessageTimedOut,
            Code::RequestTimedOut,
            Code::PurgeInflight,
            Code::NotEnoughReplicasAfterAppend,
        ] {
            assert_eq!(failed(code, true), Err(AppendError::OutcomeUnknown));
            assert_eq!(failed(code, false), Err(AppendError::OutcomeUnknown));
        }
        assert_eq!(
            map_delivery(Delivery::Canceled),
            Err(AppendError::OutcomeUnknown)
        );
    }

    #[test]
    fn purge_queue_and_pre_enqueue_failures_are_unavailable() {
        use RDKafkaErrorCode as Code;
        assert_eq!(
            failed(Code::PurgeQueue, true),
            Err(AppendError::Unavailable)
        );
        assert_eq!(
            failed(Code::QueueFull, false),
            Err(AppendError::Unavailable)
        );
        assert_eq!(
            failed(Code::UnknownTopicOrPartition, false),
            Err(AppendError::Unavailable)
        );
    }

    #[test]
    fn unlisted_error_after_enqueue_is_outcome_unknown() {
        assert_eq!(
            failed(RDKafkaErrorCode::BrokerTransportFailure, true),
            Err(AppendError::OutcomeUnknown)
        );
    }

    #[test]
    fn both_out_of_range_codes_are_tail_lost() {
        assert_eq!(
            map_consume_error(RDKafkaErrorCode::OffsetOutOfRange),
            LogError::TailLost
        );
        assert_eq!(
            map_consume_error(RDKafkaErrorCode::AutoOffsetReset),
            LogError::TailLost
        );
        assert_eq!(RDKafkaErrorCode::AutoOffsetReset as i32, -140);
        assert!(!matches!(
            map_consume_error(RDKafkaErrorCode::NoOffset),
            LogError::TailLost
        ));
    }

    #[test]
    fn unknown_stream_partition_and_other_consume_errors() {
        use RDKafkaErrorCode as Code;
        for code in [Code::UnknownTopicOrPartition, Code::UnknownTopic] {
            assert_eq!(map_consume_error(code), LogError::UnknownStream);
        }
        assert_eq!(
            map_consume_error(Code::UnknownPartition),
            LogError::UnknownPartition
        );
        assert!(matches!(
            map_consume_error(Code::BrokerTransportFailure),
            LogError::Unavailable(_)
        ));
    }

    #[test]
    fn mapped_errors_carry_no_record_bytes() {
        // The mappers take codes only; the marker proves no error string echoes input.
        for code in [
            RDKafkaErrorCode::MessageSizeTooLarge,
            RDKafkaErrorCode::Fatal,
            RDKafkaErrorCode::QueueFull,
        ] {
            let err = failed(code, false).expect_err("failure");
            assert!(!format!("{err:?}{err}").contains(SECRET_VALUE));
        }
        let consume = map_consume_error(RDKafkaErrorCode::BrokerTransportFailure);
        assert!(!format!("{consume:?}{consume}").contains(SECRET_VALUE));
    }
}
