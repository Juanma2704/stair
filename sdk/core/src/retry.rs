// SPDX-License-Identifier: Apache-2.0
//! Whether to send a request again, and after what delay (D1).

use stair_wire::RetryClass;

use crate::http::Fault;

/// Attempts per request: a page, a statement, a function call or a write chunk.
const MAX_ATTEMPTS: u32 = 3;
const FIRST_BACKOFF_MS: u32 = 200;

/// What ended one attempt without an accepted reply.
pub(crate) enum Miss {
    /// An error body with its retry class and the server's wait.
    Refused {
        retryable: RetryClass,
        retry_after_ms: Option<u64>,
    },
    /// No reply: `fault(NotSent)` or `fault(Unknown)`.
    NoReply(Fault),
}

/// What running a request twice risks.
#[derive(Clone, Copy)]
pub(crate) enum Replay {
    /// It changes nothing, or it carries an idempotency key.
    Safe,
    /// A write with no key: it may apply twice.
    UnkeyedWrite,
}

/// The delay before the next attempt, or `None` to stop. `yes` resends, `not_as_sent` and `no`
/// stop. `with_care` and a lost reply resend only a `Safe` request; `fault(NotSent)` always
/// resends. The wait is the server's `retry_after_ms`, else 200 ms doubling per attempt made.
pub(crate) fn decide(attempts_made: u32, miss: Miss, replay: Replay) -> Option<u32> {
    if attempts_made >= MAX_ATTEMPTS {
        return None;
    }
    let server_wait = match (miss, replay) {
        (
            Miss::Refused {
                retryable: RetryClass::Yes,
                retry_after_ms,
            },
            _,
        )
        | (
            Miss::Refused {
                retryable: RetryClass::YesWithCare,
                retry_after_ms,
            },
            Replay::Safe,
        ) => retry_after_ms,
        (Miss::Refused { .. }, _) | (Miss::NoReply(Fault::Unknown), Replay::UnkeyedWrite) => {
            return None;
        }
        (Miss::NoReply(_), _) => None,
    };
    let backoff = FIRST_BACKOFF_MS << attempts_made.saturating_sub(1);
    Some(server_wait.map_or(backoff, |wait| u32::try_from(wait).unwrap_or(u32::MAX)))
}
