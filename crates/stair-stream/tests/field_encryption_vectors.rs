// SPDX-License-Identifier: Apache-2.0
//! Golden vectors for the P6.1 envelope (P6.2 D9 / §14).
//!
//! Decrypts every positive entry using only this file, and checks each
//! portable negative's class.

use serde_json::Value;
use stair_bridge::SecretSource;
use stair_stream::{EncryptError, FieldReader, ReadError};
use std::fs;
use std::path::PathBuf;

fn vector_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/field_encryption_vectors.json")
}

fn load_file() -> Value {
    let bytes = fs::read(vector_path()).expect("read vector file");
    serde_json::from_slice(&bytes).expect("vector JSON")
}

fn class_of(err: &ReadError) -> &'static str {
    match err {
        ReadError::Encrypt(EncryptError::Auth { .. }) => "auth",
        ReadError::Encrypt(EncryptError::UnknownVersion { .. }) => "unknown_version",
        ReadError::Encrypt(EncryptError::BadEnvelope { .. }) => "bad_envelope",
        other => panic!("unexpected error class: {other:?}"),
    }
}

fn mount_and_open(
    root: &std::path::Path,
    key_b64: &str,
    key_name: &str,
    envelope: &str,
    org: &str,
    event_id: &str,
) -> Result<Value, ReadError> {
    fs::write(root.join(key_name), key_b64).expect("mount key");
    let mut reader = FieldReader::new(SecretSource::with_root(root));
    reader.open_field(envelope, org, event_id)
}

/// §14 golden vectors.
#[test]
fn golden_vectors_decrypt_from_file_only() {
    let file = load_file();
    let vectors = file["vectors"].as_array().expect("vectors");
    assert!(!vectors.is_empty());

    let tmp = std::env::temp_dir().join(format!(
        "stair-vectors-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    fs::create_dir_all(&tmp).expect("tmpdir");
    let _guard = DirGuard(tmp.clone());

    for (i, entry) in vectors.iter().enumerate() {
        let key = entry["key"].as_str().expect("key");
        let key_name = entry["key_name"].as_str().expect("key_name");
        let org = entry["org"].as_str().expect("org");
        let event_id = entry["event_id"].as_str().expect("event_id");
        let envelope = entry["envelope"].as_str().expect("envelope");
        let want = &entry["plaintext"];
        let got = mount_and_open(&tmp, key, key_name, envelope, org, event_id)
            .unwrap_or_else(|e| panic!("vector {i} ({key_name}): {e}"));
        assert_eq!(&got, want, "vector {i} plaintext");
    }
}

/// §14 golden vectors: portable negatives.
#[test]
fn golden_vectors_portable_negatives() {
    let file = load_file();
    let negatives = file["negative"].as_array().expect("negative");
    assert_eq!(negatives.len(), 7);

    let tmp = std::env::temp_dir().join(format!(
        "stair-vectors-neg-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    fs::create_dir_all(&tmp).expect("tmpdir");
    let _guard = DirGuard(tmp.clone());

    for entry in negatives {
        let id = entry["id"].as_str().expect("id");
        let class = entry["class"].as_str().expect("class");
        let key = entry["key"].as_str().expect("key");
        let org = entry["org"].as_str().expect("org");
        let event_id = entry["event_id"].as_str().expect("event_id");
        let envelope = entry["envelope"].as_str().expect("envelope");
        let parsed = stair_stream::EnvelopeRef::parse(envelope);
        let key_name = match parsed {
            Ok(r) => r.key_name().as_str().to_owned(),
            Err(_) => "acme.field-key-1".to_owned(),
        };
        let err = mount_and_open(&tmp, key, &key_name, envelope, org, event_id).expect_err(id);
        assert_eq!(class_of(&err), class, "{id}");
    }
}

/// §14 vector self-description — format keys a foreign reader needs.
#[test]
fn vector_file_is_self_describing() {
    let file = load_file();
    let fmt = &file["format"];
    for key in [
        "alg",
        "key_encoding",
        "key_length_bytes",
        "nonce_length_bytes",
        "tag_length_bytes",
        "min_blob_length_bytes",
        "blob_layout",
        "blob_encoding",
        "envelope_grammar",
        "envelope_prefix",
        "envelope_version",
        "key_name_charset",
        "aad",
        "plaintext_encoding",
        "nonce_encoding",
    ] {
        assert!(fmt.get(key).is_some(), "format.{key}");
    }
    assert_eq!(fmt["alg"], "AES-256-GCM");
}

struct DirGuard(std::path::PathBuf);

impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
