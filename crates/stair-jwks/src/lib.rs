// SPDX-License-Identifier: Apache-2.0
//! JWT verifier: one configured issuer and audience, `RS256` or `ES256`, keys fetched from one JWKS URL
//! (P13.5 PD3, PD4; P17.5 PD2). The `act` and `sub`-form rules belong to the caller.

use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use jsonwebtoken::errors::ErrorKind;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use reqwest::Url;
use serde_json::Value;
use tokio::sync::Mutex;
use tokio::time::Instant;

/// A key set older than this is refetched before use; a failed refetch then answers `Unavailable`.
const KEY_SET_MAX_AGE: Duration = Duration::from_secs(10 * 60);
/// An unknown `kid` refetches at most once per this long, counted from the last fetch.
const REFETCH_COOLDOWN: Duration = Duration::from_secs(30);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);
/// Clock skew allowed on `exp` and `nbf`.
const CLOCK_LEEWAY_SECS: u64 = 30;

pub type Claims = serde_json::Map<String, Value>;

#[derive(Debug, thiserror::Error)]
pub enum VerifyError {
    #[error("token refused")]
    Refused,
    #[error("signing keys unavailable")]
    Unavailable,
}

pub struct Verifier {
    issuer: String,
    audience: String,
    jwks_url: Url,
    client: reqwest::Client,
    cache: std::sync::Mutex<KeyCache>,
    /// Lets one caller fetch at a time without holding `cache`.
    fetch_gate: Mutex<()>,
    /// Counts finished fetches, read outside the lock so a waiter can tell a fetch ran while it queued.
    fetches: AtomicU64,
}

#[derive(Default)]
struct KeyCache {
    held: Option<KeySet>,
    last_fetch: Option<Fetch>,
}

struct KeySet {
    keys: JwkSet,
    fetched_at: Instant,
}

#[derive(Clone, Copy)]
struct Fetch {
    at: Instant,
    failed: bool,
}

impl Verifier {
    /// No scheme check; callers refuse a non-`https` JWKS URL at their configuration boundary.
    pub fn new(issuer: String, audience: String, jwks_url: Url) -> Verifier {
        Verifier {
            issuer,
            audience,
            jwks_url,
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("a client with default TLS settings builds"),
            cache: std::sync::Mutex::default(),
            fetch_gate: Mutex::new(()),
            fetches: AtomicU64::new(0),
        }
    }

    /// The verified claims. A key-set failure is `Unavailable`; every other failure is `Refused`.
    pub async fn verify(&self, token: &str) -> Result<Claims, VerifyError> {
        let header = decode_header(token).map_err(|_| refuse("header"))?;
        let alg = match header.alg {
            Algorithm::RS256 | Algorithm::ES256 => header.alg,
            _ => return Err(refuse("alg")),
        };
        let kid = header.kid.ok_or_else(|| refuse("kid"))?;
        let key = self.key_for(&kid, alg).await?;

        let mut validation = Validation::new(alg);
        validation.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[&self.audience]);
        validation.leeway = CLOCK_LEEWAY_SECS;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        let claims = decode::<Claims>(token, &key, &validation)
            .map_err(|error| refuse(check_name(error.kind())))?
            .claims;

        if !claims.get("sub").is_some_and(Value::is_string) {
            return Err(refuse("sub"));
        }
        Ok(claims)
    }

    /// The decoding key for `kid`, fetching the key set when PD4 says to. The cache lock is
    /// never held across the fetch: `fetch_gate` lets one caller fetch while the others queue,
    /// and a caller whose key is held never waits for it.
    async fn key_for(&self, kid: &str, alg: Algorithm) -> Result<DecodingKey, VerifyError> {
        if self.should_refetch(kid, false) {
            let fetches_before_wait = self.fetches.load(Ordering::Relaxed);
            let _fetching = self.fetch_gate.lock().await;
            let fetched_while_waiting = self.fetches.load(Ordering::Relaxed) != fetches_before_wait;
            if self.should_refetch(kid, fetched_while_waiting) {
                self.refresh().await;
            }
        }

        let cache = self.cache();
        let held = cache
            .held
            .as_ref()
            .filter(|held| held.fetched_at.elapsed() < KEY_SET_MAX_AGE)
            .ok_or_else(unavailable)?;
        let Some(jwk) = held.keys.find(kid) else {
            return Err(if cache.last_fetch.is_some_and(|fetch| fetch.failed) {
                unavailable()
            } else {
                refuse("kid")
            });
        };
        let key = DecodingKey::from_jwk(jwk).map_err(|_| refuse("key"))?;
        if key.family() != alg.family() {
            return Err(refuse("key type"));
        }
        Ok(key)
    }

    fn should_refetch(&self, kid: &str, fetched_while_waiting: bool) -> bool {
        let cache = self.cache();
        let now = Instant::now();
        let last_failed = cache.last_fetch.is_some_and(|fetch| fetch.failed);
        match &cache.held {
            // The fetch this call waited on failed: share its answer, no second fetch.
            Some(held) if now - held.fetched_at >= KEY_SET_MAX_AGE => {
                !(fetched_while_waiting && last_failed)
            }
            Some(held) => {
                held.keys.find(kid).is_none()
                    && cache
                        .last_fetch
                        .is_none_or(|fetch| now - fetch.at >= REFETCH_COOLDOWN)
            }
            None => !(fetched_while_waiting && last_failed),
        }
    }

    async fn refresh(&self) {
        let fetched = self.fetch_keys().await;
        self.fetches.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let mut cache = self.cache();
        cache.last_fetch = Some(Fetch {
            at: now,
            failed: fetched.is_err(),
        });
        match fetched {
            Ok(keys) => {
                cache.held = Some(KeySet {
                    keys,
                    fetched_at: now,
                })
            }
            Err(error) => tracing::warn!(%error, "jwks fetch failed"),
        }
    }

    /// Never held across an `.await`.
    fn cache(&self) -> std::sync::MutexGuard<'_, KeyCache> {
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn fetch_keys(&self) -> Result<JwkSet, reqwest::Error> {
        self.client
            .get(self.jwks_url.clone())
            .timeout(FETCH_TIMEOUT)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }
}

/// Logs which check failed, never the token.
fn refuse(check: &'static str) -> VerifyError {
    tracing::debug!(check, "token refused");
    VerifyError::Refused
}

fn unavailable() -> VerifyError {
    VerifyError::Unavailable
}

fn check_name(kind: &ErrorKind) -> &'static str {
    match kind {
        ErrorKind::InvalidSignature => "signature",
        ErrorKind::MissingRequiredClaim(_) => "required claim",
        ErrorKind::ExpiredSignature => "exp",
        ErrorKind::ImmatureSignature => "nbf",
        ErrorKind::InvalidIssuer => "iss",
        ErrorKind::InvalidAudience => "aud",
        _ => "token",
    }
}

/// The payload of a three-segment token, without any check. Selects a family only.
pub fn unverified_claims(token: &str) -> Option<Claims> {
    if token.split('.').count() != 3 {
        return None;
    }
    jsonwebtoken::dangerous::insecure_decode_claims(token).ok()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::Router;
    use axum::extract::State;
    use axum::http::{StatusCode, Uri};
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use jsonwebtoken::{EncodingKey, Header};
    use serde_json::json;

    use super::*;

    const ISSUER: &str = "https://issuer.test";
    const AUDIENCE: &str = "stair";
    const JWKS_PATH: &str = "/keys/jwks.json";
    const RSA_KID: &str = "rsa-1";
    const EC_KID: &str = "ec-1";
    /// Throwaway test keys, generated for this file. Never used outside it.
    const RSA_PKCS1_DER: &str = "MIIEogIBAAKCAQEA6BM1EJy2H+Dzo7jDmGJzGQX2hQRnEdKPLS9DlOdd/s4amsLz4qQqvn1cR/gmTByizfHLCFZOs9FKf74TfuC6v4yZ9lVMJXi26WuZ7LTY/McYKBQRrpPu8Klqe4Nhhf1+iCUOJXTAF2Y6J0WVr5oCoI1DYA+6dqkGln5tnk9xcy2Sp2I4M+2NBP63DdYTRUOukI3kIN4QU27V8I9S/rcaiK25TKCjXFg83nZw4no8xmnbmVE/8VJ2egZZ1M+JlEbYqAwDl1ccKx1zsfU2D/s5G3AJkeQa0mSrqm4HptZSU2PXRSq6gHU/mEzT+yVW4YgvXfS10xFQRmNt8r7W/IptowIDAQABAoIBAAiynfy3MttmmrSaU+vqvKksBqPQZdO0+LXwnVX/7Q9QrPSVG+WoBQx9aRXIoH7RXLsSAp79+EmK+k5nuRYg2NiDx31qj8XTv8Wali4MTrMvYjtjGfdZOgCxCMZqRrk3DL5dGfbTaL03xDQwMNgs+HsJI4Sx8jYVenBUR311OSl5pUzIt6tl1Fa1Xxpi0rp1RVFfQodgzOZ2Up0M5G8hjeF4gGIDb6kefx5qNph3jkeL6uV6eCFaldCK/Q3UgT6U0pQXE/6lXTDFNI4IK2Mx6U/zpilxO7TP9BrcsCMmSYi1RP+nQDAZTDUWhVvQ8M7g8I9W8Lx+eB2rnEc3lpL9lmkCgYEA7jt53jtanqHbuBhfBP4WHTTT/2+x6qFw3FNrYh10+ZLzc9UDZQs5dtu2swCji2/7lDY4iO4HFzvjQy/EWJlzTgUqZRTuc/zk5As+GTs1BFXE6FiUQknEqC1HN1YbKd6/Pkt2xaTAGQ+xmBAi31revXqdoWR/FBWceSXlVGmPm38CgYEA+WIrzQudvFLTAvyEt+MUU6bqySF5FChuorEutYf6wOcN8D10QQgKl2OlBF9PnxEJkjjIyyBHL3kWRNtJiBU68B6s1IxQiQYYJ5aMG2AtO5pQgPosGgZLaVuXcMHK/d6OnZcZl+oqT3RKLtrIHl56T1GEeQb9pkHbaSe/qbPrT90CgYBp7DHkWHmTPJ4nvVZKLvsAI2P7F9uAWiWHIOQG7Nf8u5TZNKXcwF/ddBVIg4kzzyeJn44Fe+fVMcB7N/rR9fBpiSxvYx4enhvbNRB4QXXyJnx1XiUVUB1LNU6L0RIkzLA1b3IwsG7k9bBdzxbiPlH451K81qUV9gHrb6kGniTG2wKBgGhDaxynJqN93Ur6WGKpRe5TcwX0QLL01Iygl26+E1BjSaiPiPNHcWYp+uwBDUDr1pyTsR97t0dZ0L2pEO0cMzABIzEaGPGw4phqkNlBNKgetFm4PogC6bR63q391+icC/RHICQretUNQZalUdWgmnJfGoufKJ1CG4GzZKaG2nLhAoGAZjpcCVpRLDdng3dybG1AwMk6Z3PJVnVDXzpPXWpxGIOloa8y5S80ZXluUFvpT/1q/NdDLFgH6pMxKy06ni2MtCwM7PAr5hXFJNrx1DVw670UG/CSPov2hYNOcWk2zQHuGdQjytklgBegvwSqaySJY2HSAxY6K+h81mHb/HWkZrk=";
    const RSA_N: &str = "6BM1EJy2H-Dzo7jDmGJzGQX2hQRnEdKPLS9DlOdd_s4amsLz4qQqvn1cR_gmTByizfHLCFZOs9FKf74TfuC6v4yZ9lVMJXi26WuZ7LTY_McYKBQRrpPu8Klqe4Nhhf1-iCUOJXTAF2Y6J0WVr5oCoI1DYA-6dqkGln5tnk9xcy2Sp2I4M-2NBP63DdYTRUOukI3kIN4QU27V8I9S_rcaiK25TKCjXFg83nZw4no8xmnbmVE_8VJ2egZZ1M-JlEbYqAwDl1ccKx1zsfU2D_s5G3AJkeQa0mSrqm4HptZSU2PXRSq6gHU_mEzT-yVW4YgvXfS10xFQRmNt8r7W_Iptow";
    const RSA_E: &str = "AQAB";
    const EC_PKCS8_DER: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgOMJZTOodbk72Rk6tPqVUGzVR4Lmau7JuYG8NRPD72JChRANCAARLPWgYquj78ci5ZdVTeA+hnojgbBaEg0z8OVQMOExBV5wGMUn4luwoNCVWssnLgQGu1be6CXKBStJ9r6FFHFoI";
    const EC_X: &str = "Sz1oGKro-_HIuWXVU3gPoZ6I4GwWhINM_DlUDDhMQVc";
    const EC_Y: &str = "nAYxSfiW7Cg0JVayycuBAa7Vt7oJcoFK0n2voUUcWgg";

    #[derive(Clone, Copy)]
    enum Reply {
        Keys,
        ServerError,
        Hang,
    }

    /// An in-test JWKS server that serves one fixed body and records every path it receives.
    struct KeyServer {
        body: StdMutex<String>,
        reply: StdMutex<Reply>,
        paths: StdMutex<Vec<String>>,
    }

    impl KeyServer {
        fn requests(&self) -> usize {
            self.paths.lock().unwrap().len()
        }

        fn serve(&self, kids: &[&str]) {
            *self.body.lock().unwrap() = jwks(kids);
            *self.reply.lock().unwrap() = Reply::Keys;
        }

        fn reply(&self, reply: Reply) {
            *self.reply.lock().unwrap() = reply;
        }
    }

    fn jwks(kids: &[&str]) -> String {
        let keys: Vec<_> = kids
            .iter()
            .map(|kid| match *kid {
                RSA_KID => json!({"kty": "RSA", "kid": kid, "n": RSA_N, "e": RSA_E}),
                EC_KID => json!({"kty": "EC", "kid": kid, "crv": "P-256", "x": EC_X, "y": EC_Y}),
                // A real key of the wrong type for the RSA/EC fixtures is not needed: a
                // `kid` that names no key is the unknown-`kid` case.
                other => panic!("no fixture key for {other}"),
            })
            .collect();
        json!({ "keys": keys }).to_string()
    }

    async fn record_and_reply(
        State(server): State<Arc<KeyServer>>,
        uri: Uri,
    ) -> (StatusCode, String) {
        server.paths.lock().unwrap().push(uri.path().to_owned());
        let reply = *server.reply.lock().unwrap();
        match reply {
            Reply::Keys => (StatusCode::OK, server.body.lock().unwrap().clone()),
            Reply::ServerError => (StatusCode::INTERNAL_SERVER_ERROR, String::new()),
            Reply::Hang => std::future::pending().await,
        }
    }

    /// A server holding both fixture keys, and a verifier pointed at it.
    async fn fixture() -> (Arc<KeyServer>, Verifier) {
        let server = Arc::new(KeyServer {
            body: StdMutex::new(jwks(&[RSA_KID, EC_KID])),
            reply: StdMutex::new(Reply::Keys),
            paths: StdMutex::default(),
        });
        let app = Router::new()
            .fallback(record_and_reply)
            .with_state(server.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!(
            "http://{}{JWKS_PATH}",
            listener.local_addr().unwrap()
        ))
        .unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        // A paused clock jumps to the next timer whenever the runtime idles, and a socket round trip
        // idles it: the 5 s fetch timeout would fire at once. A task that never sleeps keeps the
        // clock still, so only `advance` moves it.
        tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
        (server, Verifier::new(ISSUER.into(), AUDIENCE.into(), url))
    }

    fn now_secs() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64
    }

    fn claims() -> Value {
        json!({"iss": ISSUER, "aud": AUDIENCE, "sub": "u_123", "exp": now_secs() + 300})
    }

    fn with(mut claims: Value, name: &str, value: Value) -> Value {
        claims[name] = value;
        claims
    }

    fn without(mut claims: Value, name: &str) -> Value {
        claims.as_object_mut().unwrap().remove(name);
        claims
    }

    fn sign_with(alg: Algorithm, kid: Option<&str>, claims: &Value) -> String {
        let key = match alg.family() {
            jsonwebtoken::AlgorithmFamily::Rsa => {
                EncodingKey::from_rsa_der(&STANDARD.decode(RSA_PKCS1_DER).unwrap())
            }
            _ => EncodingKey::from_ec_der(&STANDARD.decode(EC_PKCS8_DER).unwrap()),
        };
        let mut header = Header::new(alg);
        header.kid = kid.map(str::to_owned);
        jsonwebtoken::encode(&header, claims, &key).unwrap()
    }

    fn rs256(claims: &Value) -> String {
        sign_with(Algorithm::RS256, Some(RSA_KID), claims)
    }

    fn es256(claims: &Value) -> String {
        sign_with(Algorithm::ES256, Some(EC_KID), claims)
    }

    fn b64url(bytes: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    fn assert_unauthenticated(result: Result<Claims, VerifyError>, case: &str) {
        assert!(
            matches!(result, Err(VerifyError::Refused)),
            "{case}: {result:?}"
        );
    }

    fn assert_unavailable(result: Result<Claims, VerifyError>, case: &str) {
        assert!(
            matches!(result, Err(VerifyError::Unavailable)),
            "{case}: {result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_algorithms_rs256_and_es256_verify_and_return_sub() {
        let (_server, verifier) = fixture().await;
        assert_eq!(
            verifier.verify(&rs256(&claims())).await.unwrap()["sub"],
            "u_123"
        );
        assert_eq!(
            verifier.verify(&es256(&claims())).await.unwrap()["sub"],
            "u_123"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_algorithms_near_misses_are_unauthenticated() {
        let (server, verifier) = fixture().await;
        let none = format!(
            "{}.{}.",
            b64url(
                json!({"alg": "none", "kid": RSA_KID})
                    .to_string()
                    .as_bytes()
            ),
            b64url(claims().to_string().as_bytes()),
        );
        let rsa_public_modulus = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(RSA_N)
            .unwrap();
        let mut hs256_header = Header::new(Algorithm::HS256);
        hs256_header.kid = Some(RSA_KID.to_owned());
        let hs256_with_public_key = jsonwebtoken::encode(
            &hs256_header,
            &claims(),
            &EncodingKey::from_secret(&rsa_public_modulus).unwrap(),
        )
        .unwrap();

        let refused_before_any_fetch = [
            ("alg none", none),
            (
                "HS256 signed with the RSA public key",
                hs256_with_public_key,
            ),
            (
                "RS256 with no kid",
                sign_with(Algorithm::RS256, None, &claims()),
            ),
            (
                "ES256 with no kid",
                sign_with(Algorithm::ES256, None, &claims()),
            ),
            ("not a token", "not-a-token".to_owned()),
        ];
        for (case, token) in refused_before_any_fetch {
            assert_unauthenticated(verifier.verify(&token).await, case);
        }
        assert_eq!(
            server.requests(),
            0,
            "no fetch for a token refused on its header"
        );

        let key_type_mismatches = [
            (
                "RS256 header naming the P-256 key",
                sign_with(Algorithm::RS256, Some(EC_KID), &claims()),
            ),
            (
                "ES256 header naming the RSA key",
                sign_with(Algorithm::ES256, Some(RSA_KID), &claims()),
            ),
        ];
        for (case, token) in key_type_mismatches {
            assert_unauthenticated(verifier.verify(&token).await, case);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_algorithms_tampered_signature_is_unauthenticated() {
        let (_server, verifier) = fixture().await;
        for token in [rs256(&claims()), es256(&claims())] {
            let (message, signature) = token.rsplit_once('.').unwrap();
            let flipped = if signature.starts_with('A') { 'B' } else { 'A' };
            let tampered = format!("{message}.{flipped}{}", &signature[1..]);
            assert_unauthenticated(verifier.verify(&tampered).await, "tampered signature");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_claims_each_required_claim_is_required() {
        let (_server, verifier) = fixture().await;
        for name in ["exp", "iss", "aud", "sub"] {
            let token = rs256(&without(claims(), name));
            assert_unauthenticated(verifier.verify(&token).await, name);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_claims_near_misses_are_unauthenticated() {
        let (_server, verifier) = fixture().await;
        let cases = [
            (
                "iss with a trailing slash",
                with(claims(), "iss", json!("https://issuer.test/")),
            ),
            ("aud another string", with(claims(), "aud", json!("other"))),
            ("sub not a string", with(claims(), "sub", json!(7))),
        ];
        for (case, claims) in cases {
            assert_unauthenticated(verifier.verify(&rs256(&claims)).await, case);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_exp_and_nbf_leeway_is_thirty_seconds() {
        let (_server, verifier) = fixture().await;
        let now = now_secs();
        let cases = [
            ("exp 25 s ago", with(claims(), "exp", json!(now - 25)), true),
            (
                "exp 35 s ago",
                with(claims(), "exp", json!(now - 35)),
                false,
            ),
            (
                "nbf 25 s ahead",
                with(claims(), "nbf", json!(now + 25)),
                true,
            ),
            (
                "nbf 35 s ahead",
                with(claims(), "nbf", json!(now + 35)),
                false,
            ),
        ];
        for (case, claims, accepted) in cases {
            let verified = verifier.verify(&rs256(&claims)).await;
            if accepted {
                assert!(verified.is_ok(), "{case}: {verified:?}");
            } else {
                assert_unauthenticated(verified, case);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_unknown_kid_refetches_once_per_cooldown() {
        let (server, verifier) = fixture().await;
        server.serve(&[RSA_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();
        assert_eq!(server.requests(), 1);

        server.serve(&[RSA_KID, EC_KID]);
        assert_unauthenticated(
            verifier.verify(&es256(&claims())).await,
            "unknown kid inside the cooldown",
        );
        assert_eq!(
            server.requests(),
            1,
            "no refetch inside 30 s of the last fetch"
        );

        tokio::time::advance(REFETCH_COOLDOWN).await;
        verifier.verify(&es256(&claims())).await.unwrap();
        assert_eq!(
            server.requests(),
            2,
            "the first unknown kid after the cooldown refetches"
        );

        let ghost = sign_with(Algorithm::RS256, Some("ghost"), &claims());
        assert_unauthenticated(
            verifier.verify(&ghost).await,
            "unknown kid after a good refetch",
        );
        assert_eq!(
            server.requests(),
            2,
            "a second unknown kid inside 30 s does not refetch"
        );
    }

    /// The cache lock is not held across a fetch: a held key verifies while another call's fetch hangs.
    #[tokio::test(start_paused = true)]
    async fn jwt_timing_held_key_verifies_while_another_fetch_hangs() {
        let (server, verifier) = fixture().await;
        server.serve(&[RSA_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();
        tokio::time::advance(REFETCH_COOLDOWN).await;
        server.reply(Reply::Hang);

        let (unknown, known) = (es256(&claims()), rs256(&claims()));
        let hung = verifier.verify(&unknown);
        tokio::pin!(hung);
        let held = tokio::select! {
            biased;
            _ = &mut hung => panic!("the fetch should hang"),
            held = verifier.verify(&known) => held,
        };

        assert_eq!(held.unwrap()["sub"], "u_123");
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_key_set_older_than_ten_minutes_refetches_before_use() {
        let (server, verifier) = fixture().await;
        verifier.verify(&rs256(&claims())).await.unwrap();
        tokio::time::advance(KEY_SET_MAX_AGE - Duration::from_secs(1)).await;
        verifier.verify(&rs256(&claims())).await.unwrap();
        assert_eq!(server.requests(), 1);

        tokio::time::advance(Duration::from_secs(1)).await;
        verifier.verify(&rs256(&claims())).await.unwrap();
        assert_eq!(server.requests(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_ten_concurrent_cold_verifies_make_one_request() {
        let (server, verifier) = fixture().await;
        let token = rs256(&claims());
        let verified = futures::future::join_all((0..10).map(|_| verifier.verify(&token))).await;
        assert!(verified.iter().all(Result::is_ok), "{verified:?}");
        assert_eq!(server.requests(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_concurrent_verifies_share_a_failed_fetch() {
        let (server, verifier) = fixture().await;
        server.reply(Reply::ServerError);
        let token = rs256(&claims());
        let verified = futures::future::join_all((0..10).map(|_| verifier.verify(&token))).await;
        assert!(
            verified
                .into_iter()
                .all(|reply| matches!(reply, Err(VerifyError::Unavailable)))
        );
        assert_eq!(server.requests(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_timing_fetch_hung_past_five_seconds_is_unavailable() {
        let (server, verifier) = fixture().await;
        server.reply(Reply::Hang);
        let token = rs256(&claims());
        let started = Instant::now();
        let (verified, ()) = tokio::join!(verifier.verify(&token), async {
            tokio::time::advance(FETCH_TIMEOUT).await;
        });
        assert_unavailable(verified, "hung fetch");
        assert_eq!(started.elapsed(), FETCH_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_outage_at_start_is_unavailable_until_a_fetch_succeeds() {
        let (server, verifier) = fixture().await;
        server.reply(Reply::ServerError);
        let ghost = sign_with(Algorithm::RS256, Some("ghost"), &claims());
        assert_unavailable(verifier.verify(&ghost).await, "unknown kid, server down");
        assert_unavailable(
            verifier.verify(&rs256(&claims())).await,
            "known kid, server down",
        );

        server.serve(&[RSA_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_outage_with_a_held_set_keeps_held_kids_and_fails_unknown_ones() {
        let (server, verifier) = fixture().await;
        server.serve(&[RSA_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();

        server.reply(Reply::ServerError);
        tokio::time::advance(REFETCH_COOLDOWN).await;
        verifier.verify(&rs256(&claims())).await.unwrap();
        assert_eq!(server.requests(), 1, "a held kid needs no fetch");

        let ghost = sign_with(Algorithm::RS256, Some("ghost"), &claims());
        assert_unavailable(verifier.verify(&ghost).await, "unknown kid, refetch fails");
        assert_eq!(server.requests(), 2);
        assert_unavailable(
            verifier.verify(&ghost).await,
            "unknown kid inside the cooldown, last fetch failed",
        );
        assert_eq!(server.requests(), 2);
        verifier.verify(&rs256(&claims())).await.unwrap();

        server.serve(&[RSA_KID]);
        tokio::time::advance(REFETCH_COOLDOWN).await;
        assert_unauthenticated(
            verifier.verify(&ghost).await,
            "unknown kid after a successful refetch",
        );
        assert_eq!(server.requests(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_outage_at_max_age_makes_every_token_unavailable() {
        let (server, verifier) = fixture().await;
        verifier.verify(&rs256(&claims())).await.unwrap();

        server.reply(Reply::ServerError);
        tokio::time::advance(KEY_SET_MAX_AGE).await;
        assert_unavailable(
            verifier.verify(&rs256(&claims())).await,
            "held kid at max age",
        );
        assert_unavailable(
            verifier.verify(&es256(&claims())).await,
            "another held kid at max age",
        );

        server.serve(&[RSA_KID, EC_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn jwt_no_discovery_reads_only_the_jwks_path() {
        let (server, verifier) = fixture().await;
        server.serve(&[RSA_KID]);
        verifier.verify(&rs256(&claims())).await.unwrap();
        server.serve(&[RSA_KID, EC_KID]);
        tokio::time::advance(REFETCH_COOLDOWN).await;
        verifier.verify(&es256(&claims())).await.unwrap();
        tokio::time::advance(KEY_SET_MAX_AGE).await;
        verifier.verify(&es256(&claims())).await.unwrap();

        let paths: BTreeSet<_> = server.paths.lock().unwrap().iter().cloned().collect();
        assert_eq!(paths, BTreeSet::from([JWKS_PATH.to_owned()]));
        assert_eq!(server.requests(), 3);
    }

    #[test]
    fn unverified_claims_reads_a_three_segment_payload_only() {
        let token = rs256(&claims());
        assert_eq!(unverified_claims(&token).unwrap()["iss"], ISSUER);
        assert!(unverified_claims("a.b").is_none());
        assert!(unverified_claims("a.b.c.d").is_none());
        assert!(unverified_claims("a.!!.c").is_none());
    }
}
