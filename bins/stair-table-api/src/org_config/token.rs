// SPDX-License-Identifier: Apache-2.0
//! The provisional admin token (D-OC4): kept as a digest, compared without an early exit.

use sha2::{Digest, Sha256};

const MIN_BYTES: usize = 32;

#[derive(Debug, thiserror::Error)]
#[error("admin token is under {MIN_BYTES} bytes")]
pub struct TokenTooShort;

#[derive(Clone)]
pub struct AdminToken {
    digest: [u8; 32],
    has_dot: bool,
}

impl AdminToken {
    pub fn new(secret: &str) -> Result<Self, TokenTooShort> {
        if secret.len() < MIN_BYTES {
            return Err(TokenTooShort);
        }
        Ok(Self {
            digest: Sha256::digest(secret).into(),
            has_dot: secret.contains('.'),
        })
    }

    /// A token with a `.` could pass for a JWT-shaped token (D14), so `enforce` refuses to start with one.
    pub fn contains_dot(&self) -> bool {
        self.has_dot
    }

    /// Hashes `presented` so neither the value nor its length shows in the timing.
    pub fn matches(&self, presented: &str) -> bool {
        let digest = Sha256::digest(presented);
        self.digest
            .iter()
            .zip(digest.iter())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn short_secret_is_refused_and_match_is_exact() {
        assert!(AdminToken::new(&"a".repeat(31)).is_err());
        let secret = "s".repeat(32);
        let token = AdminToken::new(&secret).unwrap();
        assert!(token.matches(&secret));
        assert!(!token.matches(&"s".repeat(31)));
        assert!(!token.matches(""));
    }
}
