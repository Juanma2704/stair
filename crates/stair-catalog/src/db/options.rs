// SPDX-License-Identifier: Apache-2.0
//! Authority limits. Every limit lives here and nowhere else.

use std::num::NonZeroU32;
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreOptions {
    /// AUTH-16.3 per-org bound on open obligations.
    pub backlog_bound: NonZeroU32,
    /// D19 lock-session detection interval.
    pub lock_probe_interval: Duration,
    /// Longest one lock-session probe may wait for its reply before the
    /// session counts as lost (C2). Without it a probe on a half-open
    /// connection waits for TCP retransmission, minutes. Zero is refused.
    pub lock_probe_deadline: Duration,
    /// How long Postgres keeps the session of a client that went silent
    /// without closing its connection (C1). It sets the server-side TCP
    /// keepalives and `tcp_user_timeout` on every catalog connection, so a
    /// dead client's advisory lock goes in about this long instead of about
    /// two hours. Whole seconds, at least 2 s in effect. Zero is refused.
    pub dead_session_after: Duration,
    /// SQLite busy wait before a typed busy error.
    pub sqlite_busy_timeout: Duration,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            backlog_bound: NonZeroU32::new(16).expect("16 is non-zero"),
            lock_probe_interval: Duration::from_secs(1),
            lock_probe_deadline: Duration::from_secs(5),
            dead_session_after: Duration::from_secs(10),
            sqlite_busy_timeout: Duration::from_secs(30),
        }
    }
}

impl StoreOptions {
    /// Refuse a zero bound: a bound of zero would switch detection off.
    ///
    /// # Errors
    ///
    /// The name of the first zero bound.
    pub(crate) fn check_bounds(&self) -> Result<(), &'static str> {
        if self.lock_probe_interval.is_zero() {
            return Err("lock_probe_interval");
        }
        if self.lock_probe_deadline.is_zero() {
            return Err("lock_probe_deadline");
        }
        if self.dead_session_after.is_zero() {
            return Err("dead_session_after");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_16_1s_5s_10s_30s() {
        let opts = StoreOptions::default();
        assert_eq!(opts.backlog_bound.get(), 16);
        assert_eq!(opts.lock_probe_interval, Duration::from_secs(1));
        assert_eq!(opts.lock_probe_deadline, Duration::from_secs(5));
        assert_eq!(opts.dead_session_after, Duration::from_secs(10));
        assert_eq!(opts.sqlite_busy_timeout, Duration::from_secs(30));
        assert_eq!(opts.check_bounds(), Ok(()));
    }

    #[test]
    fn dead_session_zero_bounds_are_refused() {
        for (name, opts) in [
            (
                "lock_probe_interval",
                StoreOptions {
                    lock_probe_interval: Duration::ZERO,
                    ..StoreOptions::default()
                },
            ),
            (
                "lock_probe_deadline",
                StoreOptions {
                    lock_probe_deadline: Duration::ZERO,
                    ..StoreOptions::default()
                },
            ),
            (
                "dead_session_after",
                StoreOptions {
                    dead_session_after: Duration::ZERO,
                    ..StoreOptions::default()
                },
            ),
        ] {
            assert_eq!(opts.check_bounds(), Err(name));
        }
    }
}
