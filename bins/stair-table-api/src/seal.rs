// SPDX-License-Identifier: Apache-2.0
//! The source token, sealed to the integration layer's public key (P14.6 E4, PD2): only the integration layer opens it.
//!
//! X25519 ephemeral-static agreement, HKDF-SHA256 (info `radian-source-token v1`, salt = the
//! ephemeral public key then the integration layer's), AES-256-GCM with a random 96-bit nonce and AAD
//! `<org>/<source id>`, so a sealed token copied to another source does not open.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use aws_lc_rs::agreement::{self, EphemeralPrivateKey, UnparsedPublicKey, X25519};
use aws_lc_rs::rand::{SystemRandom, fill};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hkdf::Hkdf;
use serde::Serialize;
use sha2::Sha256;
use stair_table::{OrgId, SourceId};

const INFO: &[u8] = b"radian-source-token v1";
const VERSION: u8 = 1;

/// The integration layer's X25519 public key, from `STAIR_INTEGRATIONS_SEAL_KEY`.
#[derive(Clone)]
pub struct SealKey([u8; 32]);

impl SealKey {
    /// `None` unless `text` is base64url (no padding) of exactly 32 bytes.
    pub fn parse(text: &str) -> Option<SealKey> {
        let bytes = URL_SAFE_NO_PAD.decode(text.trim()).ok()?;
        bytes.try_into().ok().map(SealKey)
    }
}

/// The sealed token as the create route answers it; every field is base64url without padding.
#[derive(Debug, Serialize)]
pub struct SealedToken {
    pub v: u8,
    pub epk: String,
    pub nonce: String,
    pub ct: String,
}

#[derive(Debug, thiserror::Error)]
#[error("the source token could not be sealed")]
pub struct SealError;

/// Seals `token` for The integration layer, bound to `org` and `id`.
pub fn seal(
    key: &SealKey,
    org: &OrgId,
    id: &SourceId,
    token: &str,
) -> Result<SealedToken, SealError> {
    let ephemeral =
        EphemeralPrivateKey::generate(&X25519, &SystemRandom::new()).map_err(|_| SealError)?;
    let epk = ephemeral.compute_public_key().map_err(|_| SealError)?;
    let aes = agreement::agree_ephemeral(
        ephemeral,
        UnparsedPublicKey::new(&X25519, key.0),
        SealError,
        |shared| cipher(shared, epk.as_ref(), &key.0),
    )?;
    let mut nonce = [0u8; 12];
    fill(&mut nonce).map_err(|_| SealError)?;
    let ct = aes
        .encrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: token.as_bytes(),
                aad: aad(org, id).as_bytes(),
            },
        )
        .map_err(|_| SealError)?;
    Ok(SealedToken {
        v: VERSION,
        epk: URL_SAFE_NO_PAD.encode(epk.as_ref()),
        nonce: URL_SAFE_NO_PAD.encode(nonce),
        ct: URL_SAFE_NO_PAD.encode(ct),
    })
}

fn aad(org: &OrgId, id: &SourceId) -> String {
    format!("{}/{}", org.as_str(), id.as_str())
}

fn cipher(shared: &[u8], epk: &[u8], integrations: &[u8]) -> Result<Aes256Gcm, SealError> {
    let salt = [epk, integrations].concat();
    let mut key = [0u8; 32];
    Hkdf::<Sha256>::new(Some(&salt), shared)
        .expand(INFO, &mut key)
        .map_err(|_| SealError)?;
    Aes256Gcm::new_from_slice(&key).map_err(|_| SealError)
}

/// What The integration layer does: opens `sealed` with its private key. Tests only; the core never opens one.
#[cfg(any(test, feature = "test-util"))]
pub fn open(
    private: &[u8; 32],
    org: &OrgId,
    id: &SourceId,
    sealed: &serde_json::Value,
) -> Option<String> {
    let field = |name: &str| URL_SAFE_NO_PAD.decode(sealed.get(name)?.as_str()?).ok();
    let (epk, nonce, ct) = (field("epk")?, field("nonce")?, field("ct")?);
    if sealed.get("v")?.as_u64()? != u64::from(VERSION) || nonce.len() != 12 {
        return None;
    }
    let key = agreement::PrivateKey::from_private_key(&X25519, private).ok()?;
    let integrations = key.compute_public_key().ok()?;
    let aes = agreement::agree(
        &key,
        UnparsedPublicKey::new(&X25519, &epk),
        SealError,
        |shared| cipher(shared, &epk, integrations.as_ref()),
    )
    .ok()?;
    let plain = aes
        .decrypt(
            Nonce::from_slice(&nonce),
            Payload {
                msg: &ct,
                aad: aad(org, id).as_bytes(),
            },
        )
        .ok()?;
    String::from_utf8(plain).ok()
}

/// The public key of `private`, base64url: what an operator puts in `STAIR_INTEGRATIONS_SEAL_KEY`.
#[cfg(any(test, feature = "test-util"))]
pub fn public_key_of(private: &[u8; 32]) -> Option<String> {
    let key = agreement::PrivateKey::from_private_key(&X25519, private).ok()?;
    let public = key.compute_public_key().ok()?;
    Some(URL_SAFE_NO_PAD.encode(public.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PRIVATE: [u8; 32] = [7; 32];

    fn sealed(org: &str, id: &str) -> serde_json::Value {
        let key = SealKey::parse(&public_key_of(&PRIVATE).unwrap()).unwrap();
        let id = SourceId::parse(id).unwrap();
        serde_json::to_value(seal(&key, &OrgId::new(org), &id, "stair-svc.src-x.secret").unwrap())
            .unwrap()
    }

    /// V17: the test key opens what was sealed; another org or id as AAD does not.
    #[test]
    fn v17_the_seal_opens_only_with_its_org_and_id() {
        let id = SourceId::parse("abcdefgh12").unwrap();
        let body = sealed("acme", "abcdefgh12");
        let opened = open(&PRIVATE, &OrgId::new("acme"), &id, &body);
        assert!(
            opened.as_deref() == Some("stair-svc.src-x.secret"),
            "the test key opens it"
        );
        let other_id = SourceId::parse("abcdefgh13").unwrap();
        assert!(open(&PRIVATE, &OrgId::new("beta"), &id, &body).is_none());
        assert!(open(&PRIVATE, &OrgId::new("acme"), &other_id, &body).is_none());
        assert!(open(&[8; 32], &OrgId::new("acme"), &id, &body).is_none());
        assert_eq!(body["v"], 1);
        assert!(!body.to_string().contains("secret"), "never in plain text");
    }

    #[test]
    fn a_seal_key_is_32_bytes_of_base64url() {
        assert!(SealKey::parse(&URL_SAFE_NO_PAD.encode([1u8; 32])).is_some());
        for bad in [
            URL_SAFE_NO_PAD.encode([1u8; 31]),
            URL_SAFE_NO_PAD.encode([1u8; 33]),
            "not base64!".to_owned(),
            String::new(),
        ] {
            assert!(SealKey::parse(&bad).is_none(), "{bad}");
        }
    }
}
