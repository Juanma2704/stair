// SPDX-License-Identifier: Apache-2.0
//! AES-256-GCM field envelope and HMAC record-id blinder (`crypto` feature).
//!
//! Binding: `impl/phases/phase-6/PHASE6_P6.1_FIELD_ENCRYPTION.md` E4, E5, E9, E11, E12, E14.
//! Read path: `impl/phases/phase-6/PHASE6_P6.2_DECRYPT.md` D2–D7.

use std::collections::BTreeMap;
use std::fmt;

use aes_gcm::aead::{Aead, KeyInit, OsRng, Payload, rand_core::RngCore};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use stair_bridge::{KeyError, SecretError, SecretKey, SecretName, SecretSource};

/// AES-GCM nonce length (96 bits).
const NONCE_LEN: usize = 12;
/// AES-GCM tag length (128 bits).
const TAG_LEN: usize = 16;
/// `NONCE_LEN + TAG_LEN`. Ciphertext shorter than this is rejected before indexing.
const MIN_BLOB_LEN: usize = NONCE_LEN + TAG_LEN;

/// RN4: the stored envelope tag keeps its pre-rename bytes; existing data must stay readable.
const LEGACY_ENC_TAG: &str = "cosmos-enc";
const ENVELOPE_VERSION: u8 = 1;
const ENVELOPE_VERSION_STR: &str = "1";

/// Column name carried on [`EncryptError`] variants. The measurement is
/// `Event.value`; [`encrypt_field`] / [`decrypt_field`] take no column argument.
const COLUMN: &str = "value";

/// Info-string for the record-id subkey (E14).
const RECORD_ID_INFO: &[u8] = b"radian/record-id/v1";

type HmacSha256 = Hmac<Sha256>;

/// Additional authenticated data: `org ‖ 0x1F ‖ event_id`. No column component (E5).
///
/// Both slices must already be lowercase; the constructor asserts that.
#[derive(Clone, Copy, Debug)]
pub struct Aad<'a> {
    org: &'a str,
    event_id: &'a str,
}

impl<'a> Aad<'a> {
    /// Bind `org` and `event_id` as AAD.
    ///
    /// # Panics
    ///
    /// Panics if `org` or `event_id` contains an ASCII uppercase letter. The
    /// caller lowercases; this constructor does not.
    pub fn new(org: &'a str, event_id: &'a str) -> Self {
        assert!(
            is_ascii_lowercase_or_non_letter(org) && is_ascii_lowercase_or_non_letter(event_id),
            "Aad org and event_id must be lowercase"
        );
        Self { org, event_id }
    }

    fn as_bytes(self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.org.len() + 1 + self.event_id.len());
        out.extend_from_slice(self.org.as_bytes());
        out.push(0x1F);
        out.extend_from_slice(self.event_id.as_bytes());
        out
    }
}

fn is_ascii_lowercase_or_non_letter(s: &str) -> bool {
    s.bytes().all(|b| !b.is_ascii_uppercase())
}

fn bad_envelope() -> EncryptError {
    EncryptError::BadEnvelope {
        column: COLUMN.to_owned(),
    }
}

/// Key-free view of a `cosmos-enc:…` envelope: version and key name only.
///
/// The key name is parsed as a [`SecretName`] at this boundary (D3). Ciphertext
/// bytes are not part of the public surface.
pub struct EnvelopeRef {
    version: u8,
    key_name: SecretName,
    blob: Vec<u8>,
}

impl fmt::Debug for EnvelopeRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnvelopeRef")
            .field("version", &self.version)
            .field("key_name", &self.key_name)
            .finish()
    }
}

impl EnvelopeRef {
    /// Parse `envelope` without resolving any key.
    ///
    /// # Errors
    ///
    /// [`EncryptError::BadEnvelope`] when the string is not a well-formed
    /// envelope, including a key name that fails [`SecretName::parse`].
    /// [`EncryptError::UnknownVersion`] when the version field is a `u8`
    /// other than `1`.
    pub fn parse(envelope: &str) -> Result<Self, EncryptError> {
        let mut parts = envelope.splitn(4, ':');
        let prefix = parts.next();
        let version = parts.next();
        let key_name = parts.next();
        let payload = parts.next();
        let (Some(prefix), Some(version), Some(key_name), Some(payload)) =
            (prefix, version, key_name, payload)
        else {
            return Err(bad_envelope());
        };
        if prefix != LEGACY_ENC_TAG {
            return Err(bad_envelope());
        }
        let parsed_version = match version.parse::<u8>() {
            Ok(ENVELOPE_VERSION) if version == ENVELOPE_VERSION_STR => ENVELOPE_VERSION,
            Ok(v) => {
                return Err(EncryptError::UnknownVersion { version: v });
            }
            Err(_) => {
                return Err(bad_envelope());
            }
        };
        let key_name = SecretName::parse(key_name).map_err(|_| bad_envelope())?;
        let blob = STANDARD.decode(payload).map_err(|_| bad_envelope())?;
        if blob.len() < MIN_BLOB_LEN {
            return Err(bad_envelope());
        }
        Ok(Self {
            version: parsed_version,
            key_name,
            blob,
        })
    }

    /// Envelope format version.
    pub fn version(&self) -> u8 {
        self.version
    }

    /// Key name carried in the envelope. Already a valid [`SecretName`].
    pub fn key_name(&self) -> &SecretName {
        &self.key_name
    }
}

/// AES-256-GCM field cipher with an invocation budget and a derived record-id key.
///
/// Holds the DEK, its **name**, a monotonic invocation counter, and `K_id`
/// (HMAC-SHA256 of the DEK with [`RECORD_ID_INFO`]), derived once at
/// construction. Not `Clone`.
pub struct FieldCipher {
    key: SecretKey,
    key_name: String,
    budget: u64,
    used: u64,
    warned: bool,
    k_id: [u8; 32],
}

impl fmt::Debug for FieldCipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FieldCipher")
            .field("key", &self.key)
            .field("key_name", &self.key_name)
            .field("budget", &self.budget)
            .field("used", &self.used)
            .field("k_id", &"[32 bytes REDACTED]")
            .finish()
    }
}

impl FieldCipher {
    /// Build a cipher for `key_name` that will refuse after `budget` encrypts.
    ///
    /// Derives `K_id` here so [`Self::blind`] is a single HMAC, not two.
    pub fn new(key: SecretKey, key_name: String, budget: u64) -> Self {
        let k_id = hmac_sha256(key.as_bytes(), RECORD_ID_INFO);
        Self {
            key,
            key_name,
            budget,
            used: 0,
            warned: false,
            k_id,
        }
    }

    /// Key name written into every envelope this cipher produces.
    pub fn key_name(&self) -> &str {
        &self.key_name
    }

    /// Invocations consumed so far (does not wrap).
    pub fn used(&self) -> u64 {
        self.used
    }

    /// `true` once, the first time [`used`](Self::used) is at least 80 % of the budget.
    ///
    /// Subsequent calls return `false`. Never fires when `budget == 0` or
    /// before the first successful encrypt.
    pub fn should_warn(&mut self) -> bool {
        if self.warned || self.used == 0 || self.budget == 0 {
            return false;
        }
        if (self.used as u128) * 5 >= (self.budget as u128) * 4 {
            self.warned = true;
            true
        } else {
            false
        }
    }

    /// Encrypt `value` as compact JSON under AES-256-GCM.
    ///
    /// Output: `cosmos-enc:1:{key_name}:{base64std(nonce ‖ ct ‖ tag)}`.
    ///
    /// # Errors
    ///
    /// Returns [`EncryptError::BudgetExhausted`] when the invocation cap is
    /// reached. Returns [`EncryptError::Cipher`] if JSON serialization or the
    /// AEAD call fails.
    pub fn encrypt_field(&mut self, value: &Value, aad: Aad<'_>) -> Result<String, EncryptError> {
        let mut nonce = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce);
        self.seal(value, aad, nonce)
    }

    /// Decrypt an envelope produced by [`Self::encrypt_field`].
    ///
    /// Length-checks `12 + 16` before indexing. Unknown versions are rejected.
    ///
    /// # Errors
    ///
    /// Returns [`EncryptError::BadEnvelope`] for a malformed envelope or a
    /// blob shorter than 28 bytes. Returns [`EncryptError::UnknownVersion`]
    /// when the version field is a `u8` other than `1`. Returns
    /// [`EncryptError::Auth`] when GCM authentication fails (wrong AAD or
    /// key). Returns [`EncryptError::Cipher`] if the opened plaintext is not
    /// JSON.
    pub fn decrypt_field(&self, envelope: &str, aad: Aad<'_>) -> Result<Value, EncryptError> {
        let parsed = EnvelopeRef::parse(envelope)?;
        open_blob(&self.key, &parsed.blob, aad)
    }

    /// Deterministic HMAC-SHA256 of the compact JSON of `value` under `K_id` (E14).
    ///
    /// Same plaintext always yields the same digest; the digest is not a GCM
    /// ciphertext and must not be used as one.
    pub fn blind(&self, value: &Value) -> String {
        let encoded = serde_json::to_vec(value).unwrap_or_else(|_| b"null".to_vec());
        let digest = hmac_sha256(&self.k_id, &encoded);
        STANDARD.encode(digest)
    }

    fn seal(
        &mut self,
        value: &Value,
        aad: Aad<'_>,
        nonce: [u8; NONCE_LEN],
    ) -> Result<String, EncryptError> {
        if self.used >= self.budget {
            return Err(EncryptError::BudgetExhausted { limit: self.budget });
        }
        let plaintext = serde_json::to_vec(value).map_err(|_| EncryptError::Cipher {
            column: COLUMN.to_owned(),
        })?;
        let aad_bytes = aad.as_bytes();
        let cipher =
            Aes256Gcm::new_from_slice(self.key.as_bytes()).expect("BUG: SecretKey is 32 bytes");
        let nonce_ga = Nonce::from_slice(&nonce);
        let result = cipher.encrypt(
            nonce_ga,
            Payload {
                msg: &plaintext,
                aad: &aad_bytes,
            },
        );
        self.used = self.used.saturating_add(1);
        let ct = result.map_err(|_| EncryptError::Cipher {
            column: COLUMN.to_owned(),
        })?;
        let mut blob = Vec::with_capacity(NONCE_LEN + ct.len());
        blob.extend_from_slice(&nonce);
        blob.extend_from_slice(&ct);
        Ok(format!(
            "{LEGACY_ENC_TAG}:{ENVELOPE_VERSION}:{key}:{b64}",
            key = self.key_name,
            b64 = STANDARD.encode(blob)
        ))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac =
        <HmacSha256 as Mac>::new_from_slice(key).expect("BUG: HMAC-SHA256 accepts a 32-byte key");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn open_blob(key: &SecretKey, blob: &[u8], aad: Aad<'_>) -> Result<Value, EncryptError> {
    let nonce = Nonce::from_slice(&blob[..NONCE_LEN]);
    let ct = &blob[NONCE_LEN..];
    let aad_bytes = aad.as_bytes();
    let cipher = Aes256Gcm::new_from_slice(key.as_bytes()).expect("BUG: SecretKey is 32 bytes");
    let plaintext = cipher
        .decrypt(
            nonce,
            Payload {
                msg: ct,
                aad: &aad_bytes,
            },
        )
        .map_err(|_| EncryptError::Auth {
            column: COLUMN.to_owned(),
        })?;
    serde_json::from_slice(&plaintext).map_err(|_| EncryptError::Cipher {
        column: COLUMN.to_owned(),
    })
}

/// Why encrypt or decrypt failed. Variants carry names and limits only (E11).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EncryptError {
    /// AEAD encrypt/decrypt or JSON (de)serialize failed.
    #[error("cipher failed for column {column}")]
    Cipher {
        /// Measurement field name. Never a value.
        column: String,
    },
    /// Invocation cap reached. The counter does not wrap.
    #[error("encryption budget exhausted (limit {limit})")]
    BudgetExhausted {
        /// Cap that was hit.
        limit: u64,
    },
    /// Envelope is not `cosmos-enc:1:…` or the blob is shorter than 28 bytes.
    #[error("bad envelope for column {column}")]
    BadEnvelope {
        /// Measurement field name. Never a ciphertext.
        column: String,
    },
    /// Envelope version is a `u8` other than `1`.
    #[error("unknown envelope version {version}")]
    UnknownVersion {
        /// Version byte parsed from the envelope.
        version: u8,
    },
    /// GCM tag check failed (wrong AAD, wrong key, or tampered blob).
    #[error("authentication failed for column {column}")]
    Auth {
        /// Measurement field name. Never a value.
        column: String,
    },
}

/// Why a named key could not be loaded. Names and lengths only (D5, E11).
#[derive(Debug, thiserror::Error)]
pub enum KeyLoadError {
    /// [`SecretSource::resolve`] failed.
    #[error(transparent)]
    Secret(#[from] SecretError),
    /// Resolved material was not a 32-byte standard-base64 key.
    #[error(transparent)]
    Key(#[from] KeyError),
}

/// Decrypt failure. Never carries an envelope, nonce, tag, or plaintext (D5).
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// Envelope parse or AEAD/JSON failure.
    #[error(transparent)]
    Encrypt(#[from] EncryptError),
    /// The envelope's key name could not be resolved or decoded.
    #[error("failed to resolve key `{name}`: {source}")]
    Key {
        /// Name taken from the envelope. Never material.
        name: SecretName,
        /// Underlying resolve or decode error.
        #[source]
        source: KeyLoadError,
    },
}

/// `BTreeMap` key: [`SecretName`] is `Eq` + `Hash` but not `Ord`.
#[derive(Clone, PartialEq, Eq)]
struct CacheKey(SecretName);

impl PartialOrd for CacheKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CacheKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.as_str().cmp(other.0.as_str())
    }
}

/// Decrypt-only reader over the caller's secret plane (D2, D4).
///
/// Holds a [`SecretSource`] and caches **successful** resolutions for this
/// instance's lifetime. A `FieldReader` is short-lived: construct a new one
/// to pick up newly mounted or rotated material. Failed resolutions are not
/// cached, so a key mounted a moment later is found on the next call.
///
/// Not `Clone`. [`Debug`] prints the source root and the cached names, never
/// key material.
pub struct FieldReader {
    source: SecretSource,
    keys: BTreeMap<CacheKey, SecretKey>,
}

impl fmt::Debug for FieldReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FieldReader")
            .field("source", &self.source)
            .field(
                "cached",
                &self.keys.keys().map(|k| k.0.as_str()).collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl FieldReader {
    /// Build a reader over `source`. Resolves nothing until [`Self::open_field`].
    pub fn new(source: SecretSource) -> Self {
        Self {
            source,
            keys: BTreeMap::new(),
        }
    }

    /// Decrypt `envelope` under AAD `lower(org) ‖ 0x1F ‖ lower(event_id)` (D6).
    ///
    /// Lowercases `org` and `event_id` here. Tries exactly one key: the name
    /// in the envelope (D4). A string that is not a `cosmos-enc:…` envelope
    /// is [`EncryptError::BadEnvelope`], never echoed (D7).
    ///
    /// # Errors
    ///
    /// [`ReadError::Encrypt`] for a malformed envelope, unknown version, GCM
    /// authentication failure, or non-JSON plaintext. [`ReadError::Key`] when
    /// the named key cannot be resolved or decoded.
    pub fn open_field(
        &mut self,
        envelope: &str,
        org: &str,
        event_id: &str,
    ) -> Result<Value, ReadError> {
        let parsed = EnvelopeRef::parse(envelope)?;
        let org = org.to_ascii_lowercase();
        let event_id = event_id.to_ascii_lowercase();
        let aad = Aad::new(&org, &event_id);
        let key = self.load_key(parsed.key_name())?;
        Ok(open_blob(key, &parsed.blob, aad)?)
    }

    fn load_key(&mut self, name: &SecretName) -> Result<&SecretKey, ReadError> {
        let cache_key = CacheKey(name.clone());
        if !self.keys.contains_key(&cache_key) {
            let secret = self.source.resolve(name).map_err(|source| ReadError::Key {
                name: name.clone(),
                source: KeyLoadError::Secret(source),
            })?;
            let key = SecretKey::from_secret(secret).map_err(|source| ReadError::Key {
                name: name.clone(),
                source: KeyLoadError::Key(source),
            })?;
            self.keys.insert(cache_key.clone(), key);
        }
        Ok(self
            .keys
            .get(&cache_key)
            .expect("BUG: key was just inserted"))
    }
}

#[cfg(test)]
impl FieldCipher {
    /// Test-only seam: encrypt with a caller-supplied nonce. Production
    /// [`Self::encrypt_field`] always draws a fresh `OsRng` nonce.
    fn encrypt_with_nonce(
        &mut self,
        value: &Value,
        aad: Aad<'_>,
        nonce: [u8; NONCE_LEN],
    ) -> Result<String, EncryptError> {
        self.seal(value, aad, nonce)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use stair_bridge::{KeyError, Secret};
    use std::collections::HashSet;

    const KEY_B64: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY2_B64: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
    const KEY_NAME: &str = "acme.field-key-1";

    fn key() -> SecretKey {
        SecretKey::from_secret(Secret::new(KEY_B64.to_string())).expect("valid key")
    }

    fn key2() -> SecretKey {
        SecretKey::from_secret(Secret::new(KEY2_B64.to_string())).expect("valid key")
    }

    fn cipher(budget: u64) -> FieldCipher {
        FieldCipher::new(key(), KEY_NAME.to_owned(), budget)
    }

    fn aad() -> Aad<'static> {
        Aad::new("acme", "temp")
    }

    fn json_kind(v: &Value) -> &'static str {
        match v {
            Value::Null => "null",
            Value::Bool(_) => "bool",
            Value::Number(_) => "number",
            Value::String(_) => "string",
            Value::Array(_) => "array",
            Value::Object(_) => "object",
        }
    }

    #[test]
    fn round_trip_all_json_kinds() {
        let cases = [
            json!("hello"),
            json!(true),
            json!(42),
            json!(1.5),
            json!({"a": 1, "b": [null, false]}),
            json!([1, "x", null]),
            json!(null),
        ];
        let mut cipher = cipher(u64::from(u32::MAX));
        for original in cases {
            let envelope = cipher.encrypt_field(&original, aad()).expect("encrypt");
            let got = cipher.decrypt_field(&envelope, aad()).expect("decrypt");
            assert_eq!(got, original, "value mismatch for {original:?}");
            assert_eq!(
                json_kind(&got),
                json_kind(&original),
                "JSON type not preserved for {original:?}"
            );
        }
    }

    #[test]
    fn envelope_parse_four_way_split_and_rejections() {
        let mut cipher = cipher(8);
        let good = cipher.encrypt_field(&json!("x"), aad()).expect("encrypt");
        let parts: Vec<_> = good.splitn(4, ':').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "cosmos-enc");
        assert_eq!(parts[1], "1");
        assert_eq!(parts[2], KEY_NAME);

        let v2 = good.replacen(":1:", ":2:", 1);
        assert!(matches!(
            cipher.decrypt_field(&v2, aad()),
            Err(EncryptError::UnknownVersion { version: 2 })
        ));

        assert!(matches!(
            cipher.decrypt_field("cosmos-enc:1:k:!!!", aad()),
            Err(EncryptError::BadEnvelope { .. })
        ));

        let short = STANDARD.encode([0u8; MIN_BLOB_LEN - 1]);
        let short_env = format!("cosmos-enc:1:{KEY_NAME}:{short}");
        assert!(matches!(
            cipher.decrypt_field(&short_env, aad()),
            Err(EncryptError::BadEnvelope { .. })
        ));

        assert!(matches!(
            cipher.decrypt_field("cosmos-enc:1:only-three", aad()),
            Err(EncryptError::BadEnvelope { .. })
        ));
        assert!(matches!(
            cipher.decrypt_field("not-enc:1:k:YQ==", aad()),
            Err(EncryptError::BadEnvelope { .. })
        ));
    }

    #[test]
    fn nonce_freshness_one_thousand_distinct_envelopes() {
        let mut cipher = cipher(2_000);
        let value = json!("same");
        let mut seen = HashSet::with_capacity(1_000);
        for _ in 0..1_000 {
            let envelope = cipher.encrypt_field(&value, aad()).expect("encrypt");
            assert!(seen.insert(envelope), "duplicate envelope (nonce reuse)");
        }
        assert_eq!(seen.len(), 1_000);
    }

    #[test]
    fn aad_binding_org_and_event_id() {
        let mut cipher = cipher(8);
        let envelope = cipher.encrypt_field(&json!(7), aad()).expect("encrypt");
        assert_eq!(
            cipher.decrypt_field(&envelope, aad()).expect("match"),
            json!(7)
        );
        assert!(matches!(
            cipher.decrypt_field(&envelope, Aad::new("other", "temp")),
            Err(EncryptError::Auth { .. })
        ));
        assert!(matches!(
            cipher.decrypt_field(&envelope, Aad::new("acme", "other")),
            Err(EncryptError::Auth { .. })
        ));
        // Aad takes neither the staging column name nor `value`.
        let _ = Aad::new("acme", "temp");
    }

    #[test]
    fn budget_exhausted_at_cap_and_does_not_wrap() {
        let mut cipher = cipher(2);
        cipher.encrypt_field(&json!(1), aad()).expect("1");
        cipher.encrypt_field(&json!(1), aad()).expect("2");
        assert_eq!(cipher.used(), 2);
        assert_eq!(
            cipher.encrypt_field(&json!(1), aad()),
            Err(EncryptError::BudgetExhausted { limit: 2 })
        );
        assert_eq!(cipher.used(), 2);
        assert_eq!(
            cipher.encrypt_field(&json!(1), aad()),
            Err(EncryptError::BudgetExhausted { limit: 2 })
        );
        assert_eq!(cipher.used(), 2);
    }

    #[test]
    fn should_warn_fires_once_at_eighty_percent() {
        let mut cipher = cipher(10);
        for _ in 0..7 {
            cipher.encrypt_field(&json!(1), aad()).expect("encrypt");
            assert!(!cipher.should_warn());
        }
        cipher.encrypt_field(&json!(1), aad()).expect("8th");
        assert!(cipher.should_warn());
        assert!(!cipher.should_warn());
        cipher.encrypt_field(&json!(1), aad()).expect("9th");
        assert!(!cipher.should_warn());
    }

    #[test]
    fn blind_is_deterministic_and_value_sensitive() {
        let cipher = cipher(1);
        let a = json!({"n": 1});
        let b = json!({"n": 2});
        assert_eq!(cipher.blind(&a), cipher.blind(&a));
        assert_ne!(cipher.blind(&a), cipher.blind(&b));
        assert_ne!(cipher.blind(&json!(null)), cipher.blind(&json!("null")));
    }

    #[test]
    fn golden_envelope_fixed_key_and_nonce() {
        let mut cipher = cipher(1);
        let nonce = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11];
        let envelope = cipher
            .encrypt_with_nonce(&json!("hi"), aad(), nonce)
            .expect("seal");
        const GOLDEN: &str =
            "cosmos-enc:1:acme.field-key-1:AAECAwQFBgcICQoLwLwNaK8AbdWAsSKO1/PVqvTK/oE=";
        assert_eq!(envelope, GOLDEN);
        let got = cipher.decrypt_field(&envelope, aad()).expect("open");
        assert_eq!(got, json!("hi"));
    }

    #[test]
    fn debug_does_not_leak_key_material() {
        let cipher = cipher(1);
        let dbg = format!("{cipher:?}");
        assert!(!dbg.contains(KEY_B64));
        assert!(!dbg.contains("YELLOW SUBMARINE"));
        assert!(dbg.contains("[32 bytes REDACTED]"));
        assert!(
            !format!(
                "{}",
                EncryptError::BadEnvelope {
                    column: COLUMN.to_owned()
                }
            )
            .contains("cosmos-enc")
        );
    }

    fn valid_blob_b64() -> String {
        STANDARD.encode([0u8; MIN_BLOB_LEN])
    }

    fn envelope_with_key_name(name: &str) -> String {
        format!("cosmos-enc:1:{name}:{}", valid_blob_b64())
    }

    fn retarget_key_name(envelope: &str, new_name: &str) -> String {
        let mut parts = envelope.splitn(4, ':');
        let prefix = parts.next().expect("prefix");
        let version = parts.next().expect("version");
        let _ = parts.next().expect("name");
        let blob = parts.next().expect("blob");
        format!("{prefix}:{version}:{new_name}:{blob}")
    }

    struct TempRoot(std::path::PathBuf);

    impl TempRoot {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "stair-field-reader-{}-{}",
                std::process::id(),
                unique_suffix()
            ));
            std::fs::create_dir_all(&dir).expect("temp secrets dir");
            Self(dir)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }

        fn mount(&self, name: &str, material: &str) {
            std::fs::write(self.path().join(name), material).expect("mount key");
        }
    }

    impl Drop for TempRoot {
        fn drop(&mut self) {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Ok(meta) = std::fs::metadata(&self.0) {
                    let mut perm = meta.permissions();
                    perm.set_mode(0o700);
                    let _ = std::fs::set_permissions(&self.0, perm);
                }
            }
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn unique_suffix() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    }

    fn unique_name(prefix: &str) -> String {
        format!("{prefix}-{}", unique_suffix())
    }

    /// §14 envelope inspection without a key.
    #[test]
    fn envelope_ref_parse_returns_version_and_secret_name() {
        let mut cipher = cipher(1);
        let envelope = cipher.encrypt_field(&json!("x"), aad()).expect("encrypt");
        let parsed = EnvelopeRef::parse(&envelope).expect("parse");
        assert_eq!(parsed.version(), 1);
        assert_eq!(parsed.key_name().as_str(), KEY_NAME);
        let dbg = format!("{parsed:?}");
        assert!(!dbg.contains(&envelope[envelope.rfind(':').expect("blob") + 1..]));
    }

    /// §14 envelope inspection: names that fail `SecretName` are `BadEnvelope`.
    #[test]
    fn envelope_ref_parse_rejects_invalid_secret_names() {
        let long = "a".repeat(129);
        for name in ["../../etc/passwd", "", long.as_str(), "a/b"] {
            let envelope = envelope_with_key_name(name);
            assert!(
                matches!(
                    EnvelopeRef::parse(&envelope),
                    Err(EncryptError::BadEnvelope { .. })
                ),
                "expected BadEnvelope for key name {name:?}"
            );
        }
    }

    /// §14 `decrypt_field` tightening (D3).
    #[test]
    fn decrypt_field_and_reader_reject_out_of_charset_key_name() {
        let mut cipher = cipher(8);
        let good = cipher.encrypt_field(&json!(1), aad()).expect("encrypt");
        assert_eq!(
            cipher.decrypt_field(&good, aad()).expect("still opens"),
            json!(1)
        );

        let bad = retarget_key_name(&good, "../../etc/passwd");
        assert!(matches!(
            cipher.decrypt_field(&bad, aad()),
            Err(EncryptError::BadEnvelope { .. })
        ));

        let root = TempRoot::new();
        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert!(matches!(
            reader.open_field(&bad, "acme", "temp"),
            Err(ReadError::Encrypt(EncryptError::BadEnvelope { .. }))
        ));
    }

    /// §14 no filesystem touch on a bad name.
    #[test]
    fn traversal_name_never_reads_directory() {
        let root = TempRoot::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perm = std::fs::metadata(root.path()).expect("meta").permissions();
            perm.set_mode(0o000);
            std::fs::set_permissions(root.path(), perm).expect("chmod");
        }

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        let envelope = envelope_with_key_name("../../etc/passwd");
        let err = reader
            .open_field(&envelope, "acme", "temp")
            .expect_err("traversal");
        assert!(
            matches!(err, ReadError::Encrypt(EncryptError::BadEnvelope { .. })),
            "got {err:?}"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perm = std::fs::metadata(root.path()).expect("meta").permissions();
            perm.set_mode(0o700);
            std::fs::set_permissions(root.path(), perm).expect("restore");
        }
        let entries: Vec<_> = std::fs::read_dir(root.path())
            .expect("dir still listable after restore")
            .collect();
        assert!(entries.is_empty(), "directory must not have been written");
    }

    /// §14 multi-key read: second name resolves lazily.
    #[test]
    fn field_reader_multi_key_lazy_resolve() {
        let root = TempRoot::new();
        let name1 = unique_name("k1");
        let name2 = unique_name("k2");
        root.mount(&name1, KEY_B64);
        root.mount(&name2, KEY2_B64);

        let mut c1 = FieldCipher::new(key(), name1.clone(), 8);
        let mut c2 = FieldCipher::new(key2(), name2.clone(), 8);
        let e1 = c1.encrypt_field(&json!("one"), aad()).expect("e1");
        let e2 = c2.encrypt_field(&json!("two"), aad()).expect("e2");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert_eq!(
            reader.open_field(&e1, "acme", "temp").expect("open 1"),
            json!("one")
        );
        let dbg = format!("{reader:?}");
        assert!(dbg.contains(&name1), "{dbg}");
        assert!(
            !dbg.contains(&name2),
            "second name must resolve lazily: {dbg}"
        );

        assert_eq!(
            reader.open_field(&e2, "acme", "temp").expect("open 2"),
            json!("two")
        );
        let dbg = format!("{reader:?}");
        assert!(dbg.contains(&name1) && dbg.contains(&name2), "{dbg}");
    }

    /// §14 one key tried, never a second.
    #[test]
    fn field_reader_tries_only_the_named_key() {
        let root = TempRoot::new();
        let named = unique_name("absent");
        let other = unique_name("present");
        root.mount(&other, KEY_B64);

        let mut cipher = FieldCipher::new(key(), named.clone(), 8);
        let envelope = cipher.encrypt_field(&json!(7), aad()).expect("encrypt");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        let err = reader
            .open_field(&envelope, "acme", "temp")
            .expect_err("named key missing");
        match err {
            ReadError::Key {
                name,
                source: KeyLoadError::Secret(SecretError::NotFound { .. }),
            } => {
                assert_eq!(name.as_str(), named);
            }
            other => panic!("expected NotFound for the envelope name, got {other:?}"),
        }
    }

    /// §14 failed resolution is not cached (D4).
    #[test]
    fn field_reader_does_not_cache_failed_resolution() {
        let root = TempRoot::new();
        let name = unique_name("late");
        let mut cipher = FieldCipher::new(key(), name.clone(), 8);
        let envelope = cipher.encrypt_field(&json!(true), aad()).expect("encrypt");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert!(matches!(
            reader.open_field(&envelope, "acme", "temp"),
            Err(ReadError::Key { .. })
        ));

        root.mount(&name, KEY_B64);
        assert_eq!(
            reader.open_field(&envelope, "acme", "temp").expect("retry"),
            json!(true)
        );
    }

    /// §14 reader owns lowercasing (D6).
    #[test]
    fn field_reader_owns_lowercasing() {
        let root = TempRoot::new();
        let name = unique_name("case");
        root.mount(&name, KEY_B64);
        let mut cipher = FieldCipher::new(key(), name, 8);
        let envelope = cipher
            .encrypt_field(&json!(1), Aad::new("acme", "patient_bp"))
            .expect("encrypt");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert_eq!(
            reader
                .open_field(&envelope, "ACME", "Patient_BP")
                .expect("mixed case"),
            json!(1)
        );
    }

    /// §14 AAD is an assertion.
    #[test]
    fn field_reader_wrong_aad_is_auth() {
        let root = TempRoot::new();
        let name = unique_name("aad");
        root.mount(&name, KEY_B64);
        let mut cipher = FieldCipher::new(key(), name, 8);
        let envelope = cipher.encrypt_field(&json!(9), aad()).expect("encrypt");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert_eq!(
            reader.open_field(&envelope, "acme", "temp").expect("ok"),
            json!(9)
        );
        assert!(matches!(
            reader.open_field(&envelope, "other", "temp"),
            Err(ReadError::Encrypt(EncryptError::Auth { .. }))
        ));
        assert!(matches!(
            reader.open_field(&envelope, "acme", "other"),
            Err(ReadError::Encrypt(EncryptError::Auth { .. }))
        ));
        assert!(matches!(
            reader.open_field(&envelope, "temp", "acme"),
            Err(ReadError::Encrypt(EncryptError::Auth { .. }))
        ));
    }

    /// §14 plaintext input refused (D7).
    #[test]
    fn field_reader_refuses_plaintext() {
        let root = TempRoot::new();
        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        for input in ["37.2", "{\"a\":1}", ""] {
            assert!(
                matches!(
                    reader.open_field(input, "acme", "temp"),
                    Err(ReadError::Encrypt(EncryptError::BadEnvelope { .. }))
                ),
                "must not echo {input:?}"
            );
        }
    }

    /// §14 redaction.
    #[test]
    fn read_error_and_field_reader_debug_redact() {
        let root = TempRoot::new();
        let name = unique_name("redact");
        root.mount(&name, KEY_B64);
        let mut cipher = FieldCipher::new(key(), name.clone(), 8);
        let envelope = cipher
            .encrypt_field(&json!("secret-plaintext"), aad())
            .expect("encrypt");

        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        let _ = reader.open_field(&envelope, "acme", "temp").expect("open");
        let reader_dbg = format!("{reader:?}");
        assert!(reader_dbg.contains(&name), "{reader_dbg}");
        assert!(!reader_dbg.contains(KEY_B64), "{reader_dbg}");
        assert!(!reader_dbg.contains("YELLOW SUBMARINE"), "{reader_dbg}");
        assert!(!reader_dbg.contains("secret-plaintext"), "{reader_dbg}");
        assert!(!reader_dbg.contains("cosmos-enc"), "{reader_dbg}");

        let variants: Vec<ReadError> = vec![
            EncryptError::BadEnvelope {
                column: COLUMN.to_owned(),
            }
            .into(),
            EncryptError::UnknownVersion { version: 2 }.into(),
            EncryptError::Auth {
                column: COLUMN.to_owned(),
            }
            .into(),
            EncryptError::Cipher {
                column: COLUMN.to_owned(),
            }
            .into(),
            EncryptError::BudgetExhausted { limit: 1 }.into(),
            ReadError::Key {
                name: SecretName::parse(&name).expect("name"),
                source: KeyLoadError::Secret(SecretError::NotFound {
                    name: SecretName::parse(&name).expect("name"),
                }),
            },
            ReadError::Key {
                name: SecretName::parse(&name).expect("name"),
                source: KeyLoadError::Secret(SecretError::Unreadable {
                    name: SecretName::parse(&name).expect("name"),
                    source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "unreadable"),
                }),
            },
            ReadError::Key {
                name: SecretName::parse(&name).expect("name"),
                source: KeyLoadError::Key(KeyError::NotBase64),
            },
            ReadError::Key {
                name: SecretName::parse(&name).expect("name"),
                source: KeyLoadError::Key(KeyError::WrongLength {
                    expected: 32,
                    found: 16,
                }),
            },
        ];
        for err in variants {
            let debug = format!("{err:?}");
            let display = format!("{err}");
            for leak in [
                KEY_B64,
                "YELLOW SUBMARINE",
                "secret-plaintext",
                envelope.as_str(),
            ] {
                assert!(!debug.contains(leak), "Debug leaked {leak:?}: {debug}");
                assert!(
                    !display.contains(leak),
                    "Display leaked {leak:?}: {display}"
                );
            }
        }
    }

    const VECTOR_JSON: &str = include_str!("../tests/field_encryption_vectors.json");

    fn vector_file() -> Value {
        serde_json::from_str(VECTOR_JSON).expect("vector JSON")
    }

    fn parse_nonce_hex(s: &str) -> [u8; NONCE_LEN] {
        assert_eq!(s.len(), NONCE_LEN * 2, "nonce hex length");
        let mut out = [0u8; NONCE_LEN];
        for i in 0..NONCE_LEN {
            out[i] = u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).expect("nonce hex");
        }
        out
    }

    /// §14 vector self-description.
    #[test]
    fn vector_file_format_matches_crate_constants() {
        let fmt = &vector_file()["format"];
        assert_eq!(fmt["alg"], "AES-256-GCM");
        assert_eq!(fmt["key_encoding"], "base64-standard");
        assert_eq!(fmt["key_length_bytes"], 32);
        assert_eq!(fmt["nonce_length_bytes"], NONCE_LEN);
        assert_eq!(fmt["tag_length_bytes"], TAG_LEN);
        assert_eq!(fmt["min_blob_length_bytes"], MIN_BLOB_LEN);
        assert_eq!(fmt["blob_layout"], "nonce || ciphertext || tag");
        assert_eq!(fmt["blob_encoding"], "base64-standard-padded");
        assert_eq!(
            fmt["envelope_grammar"],
            "cosmos-enc:{version}:{key_name}:{blob}"
        );
        assert_eq!(fmt["envelope_prefix"], LEGACY_ENC_TAG);
        assert_eq!(fmt["envelope_version"], ENVELOPE_VERSION);
        assert_eq!(fmt["key_name_charset"], "[A-Za-z0-9._-]");
        assert_eq!(fmt["aad"], "lower(org) || 0x1F || lower(event_id)");
        assert_eq!(fmt["plaintext_encoding"], "compact JSON");
        assert_eq!(fmt["nonce_encoding"], "lowercase-hex");
    }

    /// §14 vector stability.
    #[test]
    fn vector_file_reencrypt_with_recorded_nonce_is_stable() {
        for entry in vector_file()["vectors"].as_array().expect("vectors") {
            let key_b64 = entry["key"].as_str().expect("key");
            let key_name = entry["key_name"].as_str().expect("key_name");
            let org = entry["org"].as_str().expect("org");
            let event_id = entry["event_id"].as_str().expect("event_id");
            let nonce = parse_nonce_hex(entry["nonce"].as_str().expect("nonce"));
            let plaintext = &entry["plaintext"];
            let want = entry["envelope"].as_str().expect("envelope");
            let key = SecretKey::from_secret(Secret::new(key_b64.to_owned())).expect("key");
            let mut cipher = FieldCipher::new(key, key_name.to_owned(), 8);
            let got = cipher
                .encrypt_with_nonce(plaintext, Aad::new(org, event_id), nonce)
                .expect("re-encrypt");
            assert_eq!(got, want, "kind={}", entry["kind"]);
        }
    }

    /// D9: malformed key material is Rust-only (not in the vector file).
    #[test]
    fn field_reader_malformed_key_material_is_key_error() {
        let root = TempRoot::new();
        let name = unique_name("badmat");
        root.mount(&name, "not-valid-base64!!!");
        let mut cipher = FieldCipher::new(key(), name.clone(), 8);
        let envelope = cipher.encrypt_field(&json!(1), aad()).expect("encrypt");
        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        match reader.open_field(&envelope, "acme", "temp") {
            Err(ReadError::Key {
                source: KeyLoadError::Key(KeyError::NotBase64),
                ..
            }) => {}
            other => panic!("expected KeyError::NotBase64, got {other:?}"),
        }

        let name2 = unique_name("short");
        let short_b64 = STANDARD.encode([0u8; 16]);
        root.mount(&name2, &short_b64);
        let mut cipher = FieldCipher::new(key(), name2.clone(), 8);
        let envelope = cipher.encrypt_field(&json!(1), aad()).expect("encrypt");
        match reader.open_field(&envelope, "acme", "temp") {
            Err(ReadError::Key {
                source:
                    KeyLoadError::Key(KeyError::WrongLength {
                        expected: 32,
                        found: 16,
                    }),
                ..
            }) => {}
            other => panic!("expected WrongLength, got {other:?}"),
        }
    }

    /// D9: valid GCM tag, plaintext is not JSON — Rust-only.
    #[test]
    fn decrypt_non_json_plaintext_is_cipher() {
        let nonce = [9u8; NONCE_LEN];
        let aad = aad();
        let aad_bytes = aad.as_bytes();
        let gcm = Aes256Gcm::new_from_slice(key().as_bytes()).expect("key");
        let ct = gcm
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: b"not-json",
                    aad: &aad_bytes,
                },
            )
            .expect("seal");
        let mut blob = Vec::with_capacity(NONCE_LEN + ct.len());
        blob.extend_from_slice(&nonce);
        blob.extend_from_slice(&ct);
        let envelope = format!(
            "{LEGACY_ENC_TAG}:{ENVELOPE_VERSION}:{KEY_NAME}:{b64}",
            b64 = STANDARD.encode(blob)
        );
        let cipher = cipher(1);
        assert!(matches!(
            cipher.decrypt_field(&envelope, aad),
            Err(EncryptError::Cipher { .. })
        ));

        let root = TempRoot::new();
        root.mount(KEY_NAME, KEY_B64);
        let mut reader = FieldReader::new(SecretSource::with_root(root.path()));
        assert!(matches!(
            reader.open_field(&envelope, "acme", "temp"),
            Err(ReadError::Encrypt(EncryptError::Cipher { .. }))
        ));
    }
}
