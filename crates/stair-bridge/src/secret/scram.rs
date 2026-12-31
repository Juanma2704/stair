// SPDX-License-Identifier: Apache-2.0
//! SCRAM-SHA-256 verifier for a Postgres role password (P12.44 § 1.3).

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

const ITERATIONS: u32 = 4096;
const BASE64_ALPHABET: &[u8; 64] =
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn hmac(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// PBKDF2-HMAC-SHA256 with a 32-byte output: one block, so `T1 = U1 ^ ... ^ Un`.
fn salted_password(password: &[u8], salt: &[u8; 16]) -> Zeroizing<[u8; 32]> {
    let mut u = hmac(password, &[salt, &1u32.to_be_bytes()]);
    let mut out = Zeroizing::new(u);
    for _ in 1..ITERATIONS {
        u = hmac(password, &[&u]);
        out.iter_mut().zip(u).for_each(|(o, b)| *o ^= b);
    }
    out
}

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, b)| n | u32::from(*b) << (16 - 8 * i));
        for i in 0..=chunk.len() {
            out.push(char::from(
                BASE64_ALPHABET[(n >> (18 - 6 * i) & 63) as usize],
            ));
        }
        (chunk.len()..3).for_each(|_| out.push('='));
    }
    out
}

/// `SCRAM-SHA-256$4096:<salt>$<StoredKey>:<ServerKey>` for `password` and the given salt.
pub fn scram_verifier(password: &str, salt: &[u8; 16]) -> String {
    let salted = salted_password(password.as_bytes(), salt);
    let client_key = Zeroizing::new(hmac(&*salted, &[b"Client Key"]));
    let stored_key = Sha256::digest(*client_key);
    let server_key = hmac(&*salted, &[b"Server Key"]);
    format!(
        "SCRAM-SHA-256${ITERATIONS}:{}${}:{}",
        base64(salt),
        base64(&stored_key),
        base64(&server_key)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unbase64(text: &str) -> Vec<u8> {
        let sextet = |c: u8| {
            BASE64_ALPHABET
                .iter()
                .position(|a| *a == c)
                .expect("alphabet") as u32
        };
        text.trim_end_matches('=')
            .as_bytes()
            .chunks(4)
            .flat_map(|chunk| {
                let n = chunk
                    .iter()
                    .enumerate()
                    .fold(0u32, |n, (i, c)| n | sextet(*c) << (18 - 6 * i));
                (0..chunk.len() - 1).map(move |i| (n >> (16 - 8 * i)) as u8)
            })
            .collect()
    }

    /// `(salt, rest)` of a `SCRAM-SHA-256$4096:<salt>$<rest>` text.
    fn parse(verifier: &str) -> ([u8; 16], String) {
        let body = verifier
            .strip_prefix("SCRAM-SHA-256$4096:")
            .expect("prefix");
        let (salt, rest) = body.split_once('$').expect("salt separator");
        (
            unbase64(salt).try_into().expect("16-byte salt"),
            rest.to_owned(),
        )
    }

    #[test]
    fn scram_verifier_matches_postgres_protocol_for_the_same_salt() {
        let reference = postgres_protocol::password::scram_sha_256(b"hunter2");
        let (salt, keys) = parse(&reference);
        assert_eq!(parse(&scram_verifier("hunter2", &salt)), (salt, keys));
    }

    #[test]
    fn scram_verifier_differs_for_other_password_or_salt() {
        let (salt, keys) = parse(&scram_verifier("hunter2", &[7; 16]));
        assert_eq!(salt, [7; 16]);
        assert_ne!(parse(&scram_verifier("hunter3", &salt)).1, keys);
        assert_ne!(parse(&scram_verifier("hunter2", &[8; 16])).1, keys);
    }

    #[test]
    fn scram_base64_round_trips_odd_lengths() {
        for len in 0..8u8 {
            let bytes: Vec<u8> = (0..len).collect();
            assert_eq!(unbase64(&base64(&bytes)), bytes);
        }
        assert_eq!(base64(b"Man"), "TWFu");
        assert_eq!(base64(b"Ma"), "TWE=");
    }
}
