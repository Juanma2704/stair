// SPDX-License-Identifier: Apache-2.0
//! `MemBlobs`: an in-memory [`BlobStore`] for tests (program § 5).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;

use crate::blob::{BlobError, BlobKey, BlobStore, SignedUrl};

#[derive(Default)]
struct State {
    objects: BTreeMap<String, u64>,
    unavailable: BTreeSet<String>,
    refused: BTreeSet<String>,
    presigned: Vec<(&'static str, String)>,
}

#[derive(Default)]
pub struct MemBlobs(Mutex<State>);

impl MemBlobs {
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Puts, replaces or resizes the object at `key`.
    pub fn put(&self, key: &str, size: u64) {
        self.state().objects.insert(key.to_owned(), size);
    }

    pub fn remove(&self, key: &str) {
        self.state().objects.remove(key);
    }

    /// Every call about `key` answers `Unavailable` until `clear_faults`.
    pub fn fail_unavailable(&self, key: &str) {
        self.state().unavailable.insert(key.to_owned());
    }

    /// Every call about `key` answers `Refused` until `clear_faults`.
    pub fn fail_refused(&self, key: &str) {
        self.state().refused.insert(key.to_owned());
    }

    pub fn clear_faults(&self) {
        let mut state = self.state();
        state.unavailable.clear();
        state.refused.clear();
    }

    /// `(method, key)` of every presigned URL, in order.
    pub fn presigned(&self) -> Vec<(&'static str, String)> {
        self.state().presigned.clone()
    }

    fn fault(state: &State, key: &BlobKey) -> Result<(), BlobError> {
        if state.unavailable.contains(key.as_str()) {
            return Err(BlobError::Unavailable("injected".to_owned()));
        }
        if state.refused.contains(key.as_str()) {
            return Err(BlobError::Refused("injected".to_owned()));
        }
        Ok(())
    }

    fn sign(
        &self,
        method: &'static str,
        key: &BlobKey,
        headers: Vec<(String, String)>,
        ttl: Duration,
    ) -> Result<SignedUrl, BlobError> {
        let mut state = self.state();
        Self::fault(&state, key)?;
        state.presigned.push((method, key.as_str().to_owned()));
        Ok(SignedUrl {
            method,
            url: format!("mem://bucket/{}", key.as_str()),
            headers,
            expires_at: SystemTime::now() + ttl,
        })
    }
}

#[async_trait]
impl BlobStore for MemBlobs {
    async fn head(&self, key: &BlobKey) -> Result<Option<u64>, BlobError> {
        let state = self.state();
        Self::fault(&state, key)?;
        Ok(state.objects.get(key.as_str()).copied())
    }

    async fn presign_put(
        &self,
        key: &BlobKey,
        size: u64,
        ttl: Duration,
    ) -> Result<SignedUrl, BlobError> {
        self.sign(
            "PUT",
            key,
            vec![
                ("content-length".to_owned(), size.to_string()),
                ("if-none-match".to_owned(), "*".to_owned()),
            ],
            ttl,
        )
    }

    async fn presign_get(&self, key: &BlobKey, ttl: Duration) -> Result<SignedUrl, BlobError> {
        self.sign("GET", key, Vec::new(), ttl)
    }
}
