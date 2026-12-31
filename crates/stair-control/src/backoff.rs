// SPDX-License-Identifier: Apache-2.0
//! Reconnect backoff policies with jitter, over an injected `Rng`
//! (`PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §4 rule 7, §10 invariant 12).
//!
//! Shape and constants mirror RisingWave's own
//! `ExponentialBackoff::from_millis(100).factor(5)` connect/reconnect
//! policies (`barrier/rpc.rs:219-221,310-312`); the jitter extends RW's own
//! recovery-path jitter (`barrier/worker.rs:1057-1060`, `tokio_retry::
//! strategy::jitter`) to both policies, which RW itself does not do
//! (`rpc-client-stack.md` §5/§6). Deliberately not `tokio-retry`: its jitter
//! draws from an unseedable thread-local RNG, which makes tests
//! non-deterministic — callers inject their own `Rng` instead.

use std::time::Duration;

use rand::Rng;

const INITIAL_CONNECT_BASE: Duration = Duration::from_millis(100);
const INITIAL_CONNECT_FACTOR: u32 = 5;
const INITIAL_CONNECT_CAP: Duration = Duration::from_secs(3);
const INITIAL_CONNECT_TRIES: usize = 5;

const RECONNECT_BASE: Duration = Duration::from_millis(100);
const RECONNECT_FACTOR: u32 = 5;
const RECONNECT_CAP: Duration = Duration::from_secs(60);

/// Backoff for the first connect after a worker registers: fast and bounded
/// — an unreachable worker at startup is more likely misconfigured than
/// transiently down (`rpc-client-stack.md` §5, invariant 12).
pub fn initial_connect<R: Rng>(rng: R) -> impl Iterator<Item = Duration> {
    Backoff {
        rng,
        next_delay: INITIAL_CONNECT_BASE,
        factor: INITIAL_CONNECT_FACTOR,
        cap: INITIAL_CONNECT_CAP,
        remaining: Some(INITIAL_CONNECT_TRIES),
    }
}

/// Backoff for reconnecting an established worker stream: slow, patient,
/// unbounded — the worker may be down for a while (`rpc-client-stack.md` §5,
/// invariant 12).
pub fn reconnect<R: Rng>(rng: R) -> impl Iterator<Item = Duration> {
    Backoff {
        rng,
        next_delay: RECONNECT_BASE,
        factor: RECONNECT_FACTOR,
        cap: RECONNECT_CAP,
        remaining: None,
    }
}

/// `Iterator<Item = Duration>` over an owned, injected `Rng`. `remaining ==
/// None` means unbounded (the reconnect policy); `Some(0)` ends the
/// iteration (the initial-connect policy's try budget).
struct Backoff<R> {
    rng: R,
    next_delay: Duration,
    factor: u32,
    cap: Duration,
    remaining: Option<usize>,
}

impl<R: Rng> Iterator for Backoff<R> {
    type Item = Duration;

    fn next(&mut self) -> Option<Duration> {
        if let Some(remaining) = self.remaining.as_mut() {
            *remaining = remaining.checked_sub(1)?;
        }

        let delay = self.next_delay.min(self.cap);
        self.next_delay = self.next_delay.saturating_mul(self.factor).min(self.cap);
        Some(jitter(delay, &mut self.rng))
    }
}

/// Uniform-random scale-down of `delay`, mirroring RW's own
/// `tokio_retry::strategy::jitter` (`duration.mul_f64(uniform(0, 1))`) —
/// full jitter, not a fixed multiplier, so a reconnect herd spreads out
/// rather than retrying in lockstep.
fn jitter<R: Rng>(delay: Duration, rng: &mut R) -> Duration {
    delay.mul_f64(rng.random_range(0.0..1.0))
}

#[cfg(test)]
mod tests {
    use rand::{SeedableRng, rngs::SmallRng};

    use super::*;

    #[test]
    fn initial_connect_yields_exactly_five_tries() {
        let delays: Vec<_> = initial_connect(SmallRng::seed_from_u64(1)).collect();

        assert_eq!(delays.len(), INITIAL_CONNECT_TRIES);
    }

    #[test]
    fn initial_connect_never_exceeds_the_cap() {
        assert!(
            initial_connect(SmallRng::seed_from_u64(2)).all(|delay| delay <= INITIAL_CONNECT_CAP)
        );
    }

    #[test]
    fn reconnect_is_unbounded() {
        assert_eq!(
            reconnect(SmallRng::seed_from_u64(3)).take(1_000).count(),
            1_000
        );
    }

    #[test]
    fn reconnect_never_exceeds_the_cap() {
        assert!(
            reconnect(SmallRng::seed_from_u64(4))
                .take(200)
                .all(|delay| delay <= RECONNECT_CAP)
        );
    }

    #[test]
    fn same_seed_is_deterministic() {
        let a: Vec<_> = initial_connect(SmallRng::seed_from_u64(7)).collect();
        let b: Vec<_> = initial_connect(SmallRng::seed_from_u64(7)).collect();

        assert_eq!(a, b);
    }

    #[test]
    fn different_seeds_diverge() {
        let a: Vec<_> = reconnect(SmallRng::seed_from_u64(8)).take(20).collect();
        let b: Vec<_> = reconnect(SmallRng::seed_from_u64(9)).take(20).collect();

        assert_ne!(a, b);
    }

    #[test]
    fn jitter_strictly_scales_down_a_nonzero_delay() {
        let mut rng = SmallRng::seed_from_u64(5);
        let delay = Duration::from_millis(1_000);

        assert!(jitter(delay, &mut rng) < delay);
    }
}
