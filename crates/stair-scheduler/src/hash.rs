// SPDX-License-Identifier: Apache-2.0
//! Canonical little-endian hashing for the assigner and `inputs_digest` (H-1).
//!
//! Never feed `#[derive(Hash)]` / `std::hash::Hash` into placement: those
//! impls write native endianness and are not a cross-version contract.

use std::hash::Hasher as _;

use twox_hash::XxHash64;

use crate::ids::{SpecId, WorkerId};

/// Seed is part of the reproducibility contract (`assignment.rs:215-218`).
const SEED: u64 = 0;

/// One-shot xxHash64 of an already-canonical byte slice.
pub(crate) fn xxhash64(bytes: &[u8]) -> u64 {
    XxHash64::oneshot(SEED, bytes)
}

/// Rendezvous item key: `instance_idx ‖ worker_id ‖ spec_id`, each `u32` LE.
pub(crate) fn hash_rendezvous(instance_idx: u32, worker: WorkerId, salt: SpecId) -> u64 {
    let mut buf = [0u8; 12];
    buf[0..4].copy_from_slice(&instance_idx.to_le_bytes());
    buf[4..8].copy_from_slice(&worker.get().to_le_bytes());
    buf[8..12].copy_from_slice(&salt.get().to_le_bytes());
    xxhash64(&buf)
}

/// Quota remainder tie-break: `worker_id ‖ spec_id`, each `u32` LE.
pub(crate) fn hash_quota_tie(worker: WorkerId, salt: SpecId) -> u64 {
    let mut buf = [0u8; 8];
    buf[0..4].copy_from_slice(&worker.get().to_le_bytes());
    buf[4..8].copy_from_slice(&salt.get().to_le_bytes());
    xxhash64(&buf)
}

/// Streaming hasher for [`crate::inputs_digest`]. Writes are explicit LE bytes.
pub(crate) struct CanonicalHasher(XxHash64);

impl CanonicalHasher {
    pub(crate) fn new() -> Self {
        Self(XxHash64::with_seed(SEED))
    }

    pub(crate) fn u8(&mut self, v: u8) {
        self.0.write(&[v]);
    }

    pub(crate) fn u32(&mut self, v: u32) {
        self.0.write(&v.to_le_bytes());
    }

    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        self.u32(len);
        self.0.write(bytes);
    }

    pub(crate) fn finish(self) -> u64 {
        self.0.finish()
    }
}
