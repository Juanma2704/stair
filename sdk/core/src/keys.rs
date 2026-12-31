// SPDX-License-Identifier: Apache-2.0
//! Idempotency keys (PD11). `Session::with_keys` is the test seam.

/// Yields one idempotency key per request that needs one.
pub trait KeySource: Send + Sync {
    fn next(&self) -> String;
}

/// A v4 UUID per key, from the OS on native targets and `crypto.getRandomValues` on Wasm. Its
/// 36 characters fit the server's key alphabet and 128-byte cap.
pub(crate) struct UuidV4Keys;

impl KeySource for UuidV4Keys {
    fn next(&self) -> String {
        uuid::Uuid::new_v4().to_string()
    }
}
