// SPDX-License-Identifier: Apache-2.0
//! S3 objects through one `opendal` `Operator` (PD2). The operator is the seam:
//! tests swap the memory service in. No trait of our own.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use opendal::Operator;
use opendal::services::S3;

use stair_metrics::Timer;

use super::position::hex;
use super::{PgLogConfig, PgLogError};
use crate::metrics::{self, ObjectOp};
use crate::secret::SecretSource;

/// The operator for `config.bucket`. Static keys resolve through the process secret source.
pub(super) fn operator(config: &PgLogConfig) -> Result<Operator, PgLogError> {
    let storage = &config.objects;
    let mut builder = S3::default().bucket(&config.bucket);
    if let Some(region) = &storage.region {
        builder = builder.region(region);
    }
    if let Some(endpoint) = &storage.endpoint {
        builder = builder.endpoint(endpoint);
    }
    if !storage.path_style {
        builder = builder.enable_virtual_host_style();
    }
    if let Some(keys) = &storage.credentials {
        let secrets = SecretSource::from_env();
        let resolve = |reference: &crate::secret::SecretRef| match reference {
            crate::secret::SecretRef::Literal(secret) => Ok(secret.expose().clone()),
            crate::secret::SecretRef::Named(name) => secrets
                .resolve(name)
                .map(|secret| secret.expose().clone())
                .map_err(|_| PgLogError::Config("object store credentials")),
        };
        builder = builder
            .access_key_id(&resolve(&keys.access_key_id)?)
            .secret_access_key(&resolve(&keys.secret_access_key)?);
    }
    Operator::new(builder).map_err(|_| PgLogError::Config("object store"))
}

/// `{prefix}/{instance hex}/`: every object of one stream instance lives under it.
pub(super) fn instance_prefix(prefix: &str, instance: &[u8]) -> String {
    format!("{prefix}/{}/", hex(instance))
}

/// `{prefix}/{instance hex}/{session hex}/{n}`.
pub(super) fn object_key(prefix: &str, instance: &[u8], session: &[u8], n: u64) -> String {
    format!("{}{}/{n}", instance_prefix(prefix, instance), hex(session))
}

/// Stores `payload` under `key` only if no object exists there (D-PG3).
pub(super) async fn put_new(op: &Operator, key: &str, payload: Bytes) -> opendal::Result<()> {
    let (timer, len) = (Timer::start(), payload.len() as u64);
    let put = op
        .write_with(key, payload)
        .if_not_exists(true)
        .await
        .map(drop);
    metrics::object(ObjectOp::Put, timer, &put, len);
    put
}

/// `len` bytes of `key` from `offset`.
pub(super) async fn get_range(
    op: &Operator,
    key: &str,
    offset: u64,
    len: u64,
) -> opendal::Result<Bytes> {
    let timer = Timer::start();
    let got = op
        .read_with(key)
        .range(offset..offset + len)
        .await
        .map(|buffer| buffer.to_bytes());
    let read = got.as_ref().map_or(0, |bytes| bytes.len() as u64);
    metrics::object(ObjectOp::Get, timer, &got, read);
    got
}

/// Whether `key` holds fewer than `end` bytes.
pub(super) async fn is_shorter_than(op: &Operator, key: &str, end: u64) -> opendal::Result<bool> {
    Ok(stat(op, key).await?.content_length() < end)
}

pub(super) async fn delete(op: &Operator, key: &str) -> opendal::Result<()> {
    let timer = Timer::start();
    let deleted = op.delete(key).await;
    metrics::object(ObjectOp::Delete, timer, &deleted, 0);
    deleted
}

async fn stat(op: &Operator, key: &str) -> opendal::Result<opendal::Metadata> {
    let timer = Timer::start();
    let stat = op.stat(key).await;
    metrics::object(ObjectOp::Stat, timer, &stat, 0);
    stat
}

/// Every object key under `prefix`.
pub(super) async fn list(op: &Operator, prefix: &str) -> opendal::Result<Vec<String>> {
    let timer = Timer::start();
    let listed = op.list_with(prefix).recursive(true).await;
    metrics::object(ObjectOp::List, timer, &listed, 0);
    let entries = listed?;
    Ok(entries
        .into_iter()
        .filter(|entry| entry.metadata().is_file())
        .map(|entry| entry.path().to_owned())
        .collect())
}

/// Time since `key` was last modified; `None` when the store reports none.
pub(super) async fn age(op: &Operator, key: &str) -> opendal::Result<Option<Duration>> {
    let modified = stat(op, key).await?.last_modified();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    Ok(modified.and_then(|at| {
        let seconds = u64::try_from(at.into_inner().as_second()).ok()?;
        now.checked_sub(Duration::from_secs(seconds))
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory() -> Operator {
        Operator::new(opendal::services::Memory::default()).expect("memory")
    }

    #[tokio::test]
    async fn pglog_objects_put_new_refuses_an_existing_key() {
        let op = memory();
        put_new(&op, "p/i/s/0", Bytes::from_static(b"one"))
            .await
            .expect("first");
        assert!(
            put_new(&op, "p/i/s/0", Bytes::from_static(b"two"))
                .await
                .is_err()
        );
        assert_eq!(get_range(&op, "p/i/s/0", 0, 3).await.unwrap(), "one");
    }

    #[tokio::test]
    async fn pglog_objects_range_list_delete() {
        let op = memory();
        put_new(&op, "p/i/s/0", Bytes::from_static(b"abcdef"))
            .await
            .unwrap();
        put_new(&op, "p/i/s/1", Bytes::from_static(b"x"))
            .await
            .unwrap();
        assert_eq!(get_range(&op, "p/i/s/0", 2, 3).await.unwrap(), "cde");
        let mut keys = list(&op, "p/i/").await.unwrap();
        keys.sort();
        assert_eq!(keys, ["p/i/s/0", "p/i/s/1"]);
        delete(&op, "p/i/s/0").await.unwrap();
        assert_eq!(list(&op, "p/i/").await.unwrap(), ["p/i/s/1"]);
    }
}
