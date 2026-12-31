// SPDX-License-Identifier: Apache-2.0
//! The credential key and the seal it makes (P12.44 § 1.5, D8). Only the controller holds the key.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Key, Nonce};
use rand::RngCore;
use sha2::{Digest, Sha256};
use stair_bridge::{KeyError, Secret, SecretError, SecretKey, SecretName, SecretSource};

/// The secret that holds the base64 credential key.
pub const CREDENTIAL_KEY_NAME: &str = "credential-key";
const NONCE_LEN: usize = 12;
/// Hex digits of the SHA-256 of the key that name it on a row.
const KEY_ID_HEX: usize = 8;

/// Why the credential key or a sealed value is unusable.
#[derive(Debug, thiserror::Error)]
pub enum SealError {
    /// The key is missing or is not 32 bytes of base64. Names the secret, never a value.
    #[error("secret `{CREDENTIAL_KEY_NAME}` is missing or not a 32-byte base64 key")]
    Key,
    /// The row was sealed under another key, or it failed authentication.
    #[error("sealed value cannot be opened with the credential key")]
    Undecryptable,
}

/// What a login role's sealed password is bound to.
#[must_use]
pub fn role_context(role: &str) -> String {
    format!("role:{role}")
}

/// What an org's sealed query token is bound to.
#[must_use]
pub fn query_token_context(org: &str) -> String {
    format!("query-token:{org}")
}

/// AES-256-GCM under the one credential key (P12.44 D8).
pub struct Sealer {
    key: Key<Aes256Gcm>,
    id: String,
}

impl Sealer {
    /// Resolves `credential-key` through `SecretSource`.
    ///
    /// # Errors
    ///
    /// [`SealError::Key`] when the secret is missing or is not 32 bytes of base64.
    pub fn from_secrets(secrets: &SecretSource) -> Result<Self, SealError> {
        let name = SecretName::parse(CREDENTIAL_KEY_NAME).map_err(|_| SealError::Key)?;
        let raw = secrets
            .resolve(&name)
            .map_err(|_: SecretError| SealError::Key)?;
        Self::from_key(raw)
    }

    fn from_key(raw: Secret<String>) -> Result<Self, SealError> {
        let key = SecretKey::from_secret(raw).map_err(|_: KeyError| SealError::Key)?;
        let digest = Sha256::digest(key.as_bytes());
        let id = digest
            .iter()
            .take(KEY_ID_HEX / 2)
            .map(|byte| format!("{byte:02x}"))
            .collect();
        Ok(Self {
            key: *Key::<Aes256Gcm>::from_slice(key.as_bytes()),
            id,
        })
    }

    /// The first 8 hex digits of SHA-256 of the key.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// 12-byte nonce, then the ciphertext. `context` ([`role_context`], [`query_token_context`])
    /// is authenticated with it, so a sealed value opens only for the row it was made for.
    #[must_use]
    pub fn seal(&self, context: &str, plain: &str) -> Vec<u8> {
        let mut nonce = [0u8; NONCE_LEN];
        rand::rng().fill_bytes(&mut nonce);
        let payload = Payload {
            msg: plain.as_bytes(),
            aad: context.as_bytes(),
        };
        let sealed = Aes256Gcm::new(&self.key)
            .encrypt(Nonce::from_slice(&nonce), payload)
            .expect("AES-GCM encrypts any in-memory plaintext");
        [nonce.as_slice(), &sealed].concat()
    }

    /// Refuses a row of another key id and any value that fails authentication, a value sealed
    /// for another `context` included.
    ///
    /// # Errors
    ///
    /// [`SealError::Undecryptable`] for a different key id, a short blob, another context or a
    /// failed tag.
    pub fn open(
        &self,
        row_key_id: &str,
        context: &str,
        sealed: &[u8],
    ) -> Result<Secret<String>, SealError> {
        if row_key_id != self.id || sealed.len() < NONCE_LEN {
            return Err(SealError::Undecryptable);
        }
        let (nonce, ciphertext) = sealed.split_at(NONCE_LEN);
        let payload = Payload {
            msg: ciphertext,
            aad: context.as_bytes(),
        };
        let plain = Aes256Gcm::new(&self.key)
            .decrypt(Nonce::from_slice(nonce), payload)
            .map_err(|_| SealError::Undecryptable)?;
        String::from_utf8(plain)
            .map(Secret::new)
            .map_err(|_| SealError::Undecryptable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY_A: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_B: &str = "QkxVRSBTVUJNQVJJTkUgQkxVRSBTVUJNQVJJTkUgQkw=";

    fn sealer(key: &str) -> Sealer {
        Sealer::from_key(Secret::new(key.to_owned())).expect("key")
    }

    #[test]
    fn seal_round_trips_and_two_seals_of_one_plaintext_differ() {
        let sealer = sealer(KEY_A);

        let first = sealer.seal("ctx", "hunter2");
        let second = sealer.seal("ctx", "hunter2");

        assert_ne!(first, second);
        let opened = sealer.open(sealer.id(), "ctx", &first).expect("opens");
        assert_eq!(opened.expose(), "hunter2");
    }

    #[test]
    fn seal_id_is_the_first_eight_hex_of_the_key_digest() {
        let sealer = sealer(KEY_A);
        let key = SecretKey::from_secret(Secret::new(KEY_A.to_owned())).expect("key");
        let digest = Sha256::digest(key.as_bytes());

        assert_eq!(sealer.id().len(), 8);
        assert_eq!(
            sealer.id(),
            format!(
                "{:02x}{:02x}{:02x}{:02x}",
                digest[0], digest[1], digest[2], digest[3]
            )
        );
    }

    #[test]
    fn seal_refuses_a_different_key_id_context_flipped_byte_and_short_blob() {
        let (sealer_a, sealer_b) = (sealer(KEY_A), sealer(KEY_B));
        let sealed = sealer_a.seal("ctx", "hunter2");
        let mut flipped = sealed.clone();
        *flipped.last_mut().expect("bytes") ^= 1;

        assert_ne!(sealer_a.id(), sealer_b.id());
        let undecryptable = |result: Result<Secret<String>, SealError>| {
            matches!(result, Err(SealError::Undecryptable))
        };
        assert!(undecryptable(sealer_b.open(sealer_b.id(), "ctx", &sealed)));
        assert!(undecryptable(sealer_a.open(sealer_b.id(), "ctx", &sealed)));
        assert!(undecryptable(sealer_a.open(sealer_a.id(), "ctx", &flipped)));
        assert!(undecryptable(sealer_a.open(
            sealer_a.id(),
            "ctx",
            &sealed[..NONCE_LEN - 1]
        )));
        // A value sealed for one row never opens for another.
        assert!(undecryptable(sealer_a.open(
            sealer_a.id(),
            "other",
            &sealed
        )));
    }

    #[test]
    fn seal_key_that_is_missing_or_malformed_is_refused_by_name() {
        let dir = std::env::temp_dir().join(format!("stair-seal-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let secrets = SecretSource::with_root(&dir);

        let missing = Sealer::from_secrets(&secrets).err().expect("missing");
        std::fs::write(dir.join(CREDENTIAL_KEY_NAME), "not base64 at all").expect("write");
        let malformed = Sealer::from_secrets(&secrets).err().expect("malformed");
        std::fs::write(dir.join(CREDENTIAL_KEY_NAME), KEY_A).expect("write");
        let valid = Sealer::from_secrets(&secrets);
        let _ = std::fs::remove_dir_all(&dir);

        assert!(missing.to_string().contains(CREDENTIAL_KEY_NAME));
        assert!(malformed.to_string().contains(CREDENTIAL_KEY_NAME));
        assert!(valid.is_ok());
    }
}
