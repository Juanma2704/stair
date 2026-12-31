// SPDX-License-Identifier: Apache-2.0
//! Credential wrappers that cannot leak through `Debug` / `Display` / serde.

use std::collections::HashSet;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::{LazyLock, Mutex};

use serde::Deserialize;
use serde::Serialize;
use serde::de::Deserializer;
use serde::ser::Serializer;
use thiserror::Error;

#[cfg(feature = "crypto")]
use zeroize::{Zeroize, Zeroizing};

#[cfg(feature = "crypto")]
mod scram;
#[cfg(feature = "crypto")]
pub use scram::scram_verifier;

/// Env var naming the secrets directory. Unset → [`DEFAULT_SECRETS_DIR`].
const SECRETS_DIR_ENV: &str = "STAIR_SECRETS_DIR";
const DEFAULT_SECRETS_DIR: &str = "/run/secrets";
const SECRET_NAME_MAX_LEN: usize = 128;

/// Secret the worker presents to the controller.
pub const CONTROL_TOKEN_WORKER: &str = "control-token-worker";
/// Secret the Table API and the server roles present to the controller.
pub const CONTROL_TOKEN_TABLE_API: &str = "control-token-table-api";

/// A value that must never appear in logs or serialized payloads.
///
/// Reach the inner value only through [`Secret::expose`].
#[derive(Clone, PartialEq, Eq)]
pub struct Secret<T>(T);

impl<T> Secret<T> {
    /// Wrap `inner` so it redacts under `Debug` / `Display`.
    pub const fn new(inner: T) -> Self {
        Self(inner)
    }

    /// Borrow the inner value. Call sites that log must not pass this on.
    pub const fn expose(&self) -> &T {
        &self.0
    }

    /// Unwrap the inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> fmt::Debug for Secret<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

impl<T> fmt::Display for Secret<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***")
    }
}

impl<'de, T> Deserialize<'de> for Secret<T>
where
    T: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        T::deserialize(deserializer).map(Self)
    }
}

impl<T> Serialize for Secret<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str("***")
    }
}

/// Validated secret lookup key. Wire form is a plain JSON string.
///
/// Rules: 1..=128 chars, `[A-Za-z0-9._-]` only, no leading `.`, and the name must not
/// contain `..`. Charset is the union of Kubernetes Secret keys and env var names —
/// a file-only name with `.` or `-` is legitimate. Names that must resolve
/// from both env and file should stay within `[A-Z0-9_]` by convention.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct SecretName(String);

impl SecretName {
    /// Parse `s` as a secret name.
    ///
    /// # Errors
    ///
    /// Returns [`SecretError::InvalidName`] if `s` is empty, longer than 128
    /// bytes, contains a character outside `[A-Za-z0-9._-]`, starts with `.`, or contains
    /// `..`.
    pub fn parse(s: &str) -> Result<Self, SecretError> {
        if is_valid_secret_name(s) {
            Ok(Self(s.to_owned()))
        } else {
            Err(SecretError::InvalidName)
        }
    }

    /// Borrow the inner name. Never a secret value.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn is_valid_secret_name(s: &str) -> bool {
    let len = s.len();
    (1..=SECRET_NAME_MAX_LEN).contains(&len)
        && !s.starts_with('.')
        && !s.contains("..")
        && s.bytes().all(|b| {
            matches!(
                b,
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-'
            )
        })
}

impl fmt::Display for SecretName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SecretName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for SecretName {
    type Err = SecretError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<String> for SecretName {
    type Error = SecretError;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        if is_valid_secret_name(&s) {
            Ok(Self(s))
        } else {
            Err(SecretError::InvalidName)
        }
    }
}

impl TryFrom<&str> for SecretName {
    type Error = SecretError;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Self::parse(s)
    }
}

impl<'de> Deserialize<'de> for SecretName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        SecretName::try_from(s).map_err(serde::de::Error::custom)
    }
}

/// A reference to a secret. Only [`SecretRef::Named`] may appear in serde
/// payloads (`config_blob` must never carry a credential).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretRef {
    /// Lookup key resolved by the process that opens the socket.
    Named(SecretName),
    /// In-process resolved value. Never serialized.
    Literal(Secret<String>),
}

impl SecretRef {
    /// Named reference `name`.
    ///
    /// # Panics
    ///
    /// Panics if `name` is not a valid [`SecretName`]. Untrusted input must
    /// go through [`SecretName::parse`] or serde.
    pub fn named(name: impl AsRef<str>) -> Self {
        Self::Named(
            SecretName::parse(name.as_ref()).expect("SecretRef::named requires a valid SecretName"),
        )
    }
}

impl Serialize for SecretRef {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Named(name) => {
                serializer.serialize_newtype_variant("SecretRef", 0, "Named", name)
            }
            Self::Literal(_) => Err(serde::ser::Error::custom(
                "secret literals cannot be serialized",
            )),
        }
    }
}

impl<'de> Deserialize<'de> for SecretRef {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        enum OnlyNamed {
            Named(SecretName),
        }
        match OnlyNamed::deserialize(deserializer)? {
            OnlyNamed::Named(name) => Ok(Self::Named(name)),
        }
    }
}

/// Why resolving a [`SecretName`] failed. Display never contains a secret value.
#[derive(Debug, Error)]
pub enum SecretError {
    /// The name failed [`SecretName`] validation.
    #[error("invalid secret name")]
    InvalidName,
    /// Neither the environment nor `{root}/{name}` had a value.
    #[error("secret `{name}` not found")]
    NotFound {
        /// Name that was looked up.
        name: SecretName,
    },
    /// `{root}/{name}` existed but could not be read (directory, permissions).
    #[error("secret `{name}` is unreadable")]
    Unreadable {
        /// Name that was looked up.
        name: SecretName,
        /// Underlying I/O error.
        #[source]
        source: io::Error,
    },
}

/// Resolves [`SecretRef::Named`] from process env, then `{root}/{name}`.
///
/// Env wins (demo / override). The file is the production path because a
/// syncer can refresh it in place. Secret values are never logged.
#[derive(Clone, Debug)]
pub struct SecretSource {
    root: PathBuf,
}

impl SecretSource {
    /// Read [`SECRETS_DIR_ENV`], defaulting to `/run/secrets`.
    pub fn from_env() -> Self {
        let root = match std::env::var(SECRETS_DIR_ENV) {
            Ok(path) if !path.is_empty() => PathBuf::from(path),
            _ => PathBuf::from(DEFAULT_SECRETS_DIR),
        };
        Self { root }
    }

    /// Use `root` instead of the process environment's directory.
    pub fn with_root(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The per-org namespace under this source's directory, for secrets an org document names.
    pub fn orgs(&self) -> OrgSecrets {
        OrgSecrets {
            root: self.root.clone(),
        }
    }

    /// Look up `name` from env, then `{root}/{name}`.
    ///
    /// File values are `trim_end`ed. When both sources exist, env wins and a
    /// warning is emitted once per name.
    ///
    /// # Errors
    ///
    /// [`SecretError::NotFound`] if neither source has the name.
    /// [`SecretError::Unreadable`] if the file path exists but cannot be read
    /// as a file (including when it is a directory).
    pub fn resolve(&self, name: &SecretName) -> Result<Secret<String>, SecretError> {
        if let Ok(value) = std::env::var(name.as_str()) {
            let path = self.root.join(name.as_str());
            if path.exists() {
                warn_both_sources(name, &path);
            }
            return Ok(Secret::new(value));
        }
        read_secret_file(&self.root.join(name.as_str()), name)
    }

    /// The bytes of the secret `name`, or `None` when the name is invalid or unset. For callers
    /// that only need a yes or no, such as the metrics token (P13.9 D6).
    pub fn resolve_bytes(&self, name: &str) -> Option<Vec<u8>> {
        let name = SecretName::parse(name).ok()?;
        self.resolve(&name)
            .ok()
            .map(|secret| secret.expose().as_bytes().to_vec())
    }
}

/// Folder under the secrets directory that holds one folder per org.
const ORGS_DIR: &str = "orgs";
/// Org ids that name deployment-wide segments; never an org folder.
const RESERVED_ORG_SEGMENTS: [&str; 2] = ["stair", "stream"];

/// Resolves a secret that an org document names (P13.7 ticket 12b, finding F3b): only from
/// `{root}/orgs/{org}/{name}`. No environment lookup and no fallback to `{root}/{name}`, so one
/// org can never read another org's secret or a deployment secret by naming it.
#[derive(Clone, Debug)]
pub struct OrgSecrets {
    root: PathBuf,
}

/// Why an org secret did not resolve. Names the org and the secret, never the directory or a
/// value.
#[derive(Debug, Error)]
pub enum OrgSecretError {
    /// The org id is not a single plain path segment.
    #[error("org id `{org}` cannot hold secrets")]
    InvalidOrg {
        /// The org id.
        org: String,
    },
    /// `orgs/{org}/{name}` does not exist.
    #[error("secret `{name}` not found for org `{org}`")]
    NotFound {
        /// The org id.
        org: String,
        /// The secret name.
        name: SecretName,
    },
    /// `orgs/{org}/{name}` exists but could not be read as a file.
    #[error("secret `{name}` of org `{org}` is unreadable")]
    Unreadable {
        /// The org id.
        org: String,
        /// The secret name.
        name: SecretName,
        /// Underlying I/O error.
        #[source]
        source: io::Error,
    },
}

impl OrgSecrets {
    /// Use `root` as the secrets directory; org secrets live under `{root}/orgs/`.
    pub fn with_root(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// Read `{root}/orgs/{org}/{name}`, `trim_end`ed.
    ///
    /// # Errors
    ///
    /// [`OrgSecretError::InvalidOrg`] when `org` is empty, longer than 128 bytes, holds a
    /// character outside `[A-Za-z0-9_-]` (so no `.` and no `/`) or is a reserved segment.
    /// [`OrgSecretError::NotFound`] or [`OrgSecretError::Unreadable`] for the file.
    pub fn resolve(&self, org: &str, name: &SecretName) -> Result<Secret<String>, OrgSecretError> {
        if !is_plain_org_segment(org) {
            return Err(OrgSecretError::InvalidOrg {
                org: org.to_owned(),
            });
        }
        let path = self.root.join(ORGS_DIR).join(org).join(name.as_str());
        match std::fs::read_to_string(&path) {
            Ok(raw) => Ok(Secret::new(raw.trim_end().to_owned())),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Err(OrgSecretError::NotFound {
                org: org.to_owned(),
                name: name.clone(),
            }),
            Err(source) => Err(OrgSecretError::Unreadable {
                org: org.to_owned(),
                name: name.clone(),
                source,
            }),
        }
    }
}

fn is_plain_org_segment(org: &str) -> bool {
    (1..=SECRET_NAME_MAX_LEN).contains(&org.len())
        && !RESERVED_ORG_SEGMENTS.contains(&org)
        && org
            .bytes()
            .all(|b| matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

fn read_secret_file(path: &Path, name: &SecretName) -> Result<Secret<String>, SecretError> {
    match std::fs::read_to_string(path) {
        Ok(raw) => Ok(Secret::new(raw.trim_end().to_owned())),
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            Err(SecretError::NotFound { name: name.clone() })
        }
        Err(source) => Err(SecretError::Unreadable {
            name: name.clone(),
            source,
        }),
    }
}

/// AES-256 data-encryption key. Always 32 bytes.
///
/// Construct only from a resolved [`Secret<String>`] of standard base64.
/// `Debug` and `Display` both print `[32 bytes REDACTED]`. Not `Clone`,
/// `PartialEq`, `Serialize`, or `Deserialize`.
#[cfg(feature = "crypto")]
pub struct SecretKey(Zeroizing<Box<[u8]>>);

#[cfg(feature = "crypto")]
const KEY_LEN: usize = 32;

#[cfg(feature = "crypto")]
impl SecretKey {
    /// Decode `value` as standard base64 with padding, requiring 32 bytes.
    ///
    /// Takes the secret by value and zeroizes the base64 string and the
    /// decode buffer before returning, on both success and failure.
    ///
    /// # Errors
    ///
    /// Returns [`KeyError::NotBase64`] if `value` is not standard base64 with
    /// padding.
    /// Returns [`KeyError::WrongLength`] if the decoded byte count is not 32.
    pub fn from_secret(value: Secret<String>) -> Result<Self, KeyError> {
        let mut encoded = Zeroizing::new(value.into_inner());
        let decoded = decode_std_padded(&encoded);
        encoded.zeroize();
        let mut decoded = decoded?;
        if decoded.len() != KEY_LEN {
            let found = decoded.len();
            decoded.zeroize();
            return Err(KeyError::WrongLength {
                expected: KEY_LEN,
                found,
            });
        }
        let key = std::mem::take(&mut *decoded);
        Ok(Self(Zeroizing::new(key.into_boxed_slice())))
    }

    /// Borrow the 32 key bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(feature = "crypto")]
impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[32 bytes REDACTED]")
    }
}

#[cfg(feature = "crypto")]
impl fmt::Display for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[32 bytes REDACTED]")
    }
}

/// Why parsing a [`SecretKey`] from a resolved secret failed.
///
/// Variants carry lengths only — never the secret value or decoded bytes.
#[cfg(feature = "crypto")]
#[derive(Debug, Error)]
pub enum KeyError {
    /// The value was not standard base64 with padding.
    #[error("key is not standard base64")]
    NotBase64,
    /// Decoded length was not 32 bytes.
    #[error("key length is {found}, expected {expected}")]
    WrongLength {
        /// Required decoded length (always 32).
        expected: usize,
        /// Actual decoded length.
        found: usize,
    },
}

#[cfg(feature = "crypto")]
fn decode_std_padded(input: &str) -> Result<Zeroizing<Vec<u8>>, KeyError> {
    let src = input.as_bytes();
    if !src.len().is_multiple_of(4) {
        return Err(KeyError::NotBase64);
    }
    let pad = src.iter().rev().take_while(|&&b| b == b'=').count();
    if pad > 2 {
        return Err(KeyError::NotBase64);
    }
    let body = src.len() - pad;
    if src[..body].contains(&b'=') {
        return Err(KeyError::NotBase64);
    }
    let out_len = src.len() / 4 * 3 - pad;
    let mut out = Zeroizing::new(vec![0u8; out_len]);
    let mut oi = 0usize;
    let groups = src.len() / 4;
    for (group_idx, chunk) in src.as_chunks::<4>().0.iter().enumerate() {
        let is_last = group_idx + 1 == groups;
        let digits = if is_last { 4 - pad } else { 4 };
        let mut acc = 0u32;
        for (k, &b) in chunk.iter().enumerate() {
            let d = if k < digits {
                decode_digit(b).ok_or(KeyError::NotBase64)?
            } else {
                0
            };
            acc = (acc << 6) | u32::from(d);
        }
        let n_out = if is_last { 3 - pad } else { 3 };
        if n_out > 0 {
            out[oi] = (acc >> 16) as u8;
            oi += 1;
        }
        if n_out > 1 {
            out[oi] = (acc >> 8) as u8;
            oi += 1;
        }
        if n_out > 2 {
            out[oi] = acc as u8;
            oi += 1;
        }
    }
    debug_assert_eq!(oi, out_len);
    Ok(out)
}

#[cfg(feature = "crypto")]
fn decode_digit(b: u8) -> Option<u8> {
    match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    }
}

fn warn_both_sources(name: &SecretName, path: &Path) {
    static WARNED: LazyLock<Mutex<HashSet<SecretName>>> =
        LazyLock::new(|| Mutex::new(HashSet::new()));
    {
        let mut warned = WARNED.lock().unwrap_or_else(|err| err.into_inner());
        if !warned.insert(name.clone()) {
            return;
        }
    }
    tracing::warn!(
        variable = %name,
        path = %path.display(),
        "secret resolved from environment; file also exists, environment value won"
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tracing::Event;
    use tracing::Subscriber;
    use tracing_subscriber::layer::{Context, Layer};
    use tracing_subscriber::prelude::*;

    use super::*;

    struct TempRoot(PathBuf);

    impl TempRoot {
        fn new() -> Self {
            let dir = std::env::temp_dir().join(format!(
                "stair-secret-{}-{}",
                std::process::id(),
                unique_suffix()
            ));
            std::fs::create_dir_all(&dir).expect("temp secrets dir");
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct EnvGuard {
        key: String,
    }

    impl EnvGuard {
        fn set(key: impl Into<String>, value: &str) -> Self {
            let key = key.into();
            // SAFETY: tests that mutate process env serialize on unique keys
            // and restore on drop; no other thread should observe this name.
            unsafe {
                std::env::set_var(&key, value);
            }
            Self { key }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            unsafe {
                std::env::remove_var(&self.key);
            }
        }
    }

    fn unique_suffix() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    }

    fn unique_name(prefix: &str) -> SecretName {
        SecretName::parse(&format!("{prefix}_{}", unique_suffix())).expect("valid test name")
    }

    struct WarnCount(Arc<AtomicUsize>);

    impl<S: Subscriber> Layer<S> for WarnCount {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            if *event.metadata().level() == tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[test]
    fn debug_and_display_redact_inner() {
        let secret = Secret::new("super-secret".to_string());
        assert_eq!(format!("{secret:?}"), "***");
        assert_eq!(format!("{secret}"), "***");
        assert_eq!(secret.expose(), "super-secret");
    }

    #[test]
    fn named_round_trips_json() {
        let named = SecretRef::named("kafka-sasl");
        let json = serde_json::to_string(&named).expect("serialize named");
        assert_eq!(json, r#"{"Named":"kafka-sasl"}"#);
        let back: SecretRef = serde_json::from_str(&json).expect("deserialize named");
        assert_eq!(back, named);
    }

    #[test]
    fn secret_name_round_trips_as_plain_json_string() {
        let name = SecretName::parse("kafka-sasl").expect("valid");
        let json = serde_json::to_string(&name).expect("serialize");
        assert_eq!(json, r#""kafka-sasl""#);
        let back: SecretName = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back, name);
    }

    #[test]
    fn named_rejects_traversal_empty_oversized_and_slash() {
        for raw in [
            r#"{"Named":"../../etc/passwd"}"#,
            r#"{"Named":""}"#,
            &format!(r#"{{"Named":"{}"}}"#, "a".repeat(129)),
            r#"{"Named":"a/b"}"#,
        ] {
            let err = serde_json::from_str::<SecretRef>(raw).expect_err(raw);
            assert!(
                err.to_string().contains("invalid secret name"),
                "expected InvalidName for {raw}, got {err}"
            );
        }
    }

    #[test]
    fn secret_name_accepts_dot_and_dash_file_only_names() {
        SecretName::parse("acme.serving-pw").expect("file-only charset is valid");
        SecretName::parse("a").expect("min length");
        SecretName::parse(&"a".repeat(128)).expect("max length");
    }

    #[test]
    fn org_secret_name_refuses_traversal_hidden_absolute_and_oversized() {
        let long = "a".repeat(129);
        for name in [
            "../x",
            "a/b",
            ".hidden",
            "/etc/passwd",
            long.as_str(),
            "a..b",
            "",
        ] {
            assert!(
                matches!(SecretName::parse(name), Err(SecretError::InvalidName)),
                "{name:?} was accepted"
            );
        }
    }

    fn org_file(root: &TempRoot, org: &str, name: &str, value: &str) {
        let dir = root.path().join(ORGS_DIR).join(org);
        std::fs::create_dir_all(&dir).expect("org dir");
        std::fs::write(dir.join(name), value).expect("org secret");
    }

    #[test]
    fn org_secret_resolves_only_from_the_org_folder() {
        let root = TempRoot::new();
        org_file(&root, "acme", "acme_pw", "marker-acme\n");
        org_file(&root, "acme_corp", "acme_corp_pw", "marker-corp");
        std::fs::write(root.path().join("acme_shared_pw"), "marker-root").expect("root secret");
        let orgs = SecretSource::with_root(root.path()).orgs();
        let name = |s: &str| SecretName::parse(s).expect("valid");

        let own = orgs.resolve("acme", &name("acme_pw")).expect("own secret");
        let other = orgs.resolve("acme", &name("acme_corp_pw"));
        let flat = orgs.resolve("acme", &name("acme_shared_pw"));

        assert_eq!(own.expose(), "marker-acme");
        assert!(matches!(other, Err(OrgSecretError::NotFound { .. })));
        assert!(matches!(flat, Err(OrgSecretError::NotFound { .. })));
    }

    #[test]
    fn org_secret_never_reads_the_environment() {
        let root = TempRoot::new();
        let name = unique_name("ACME_ORG_SECRET");
        let _env = EnvGuard::set(name.as_str(), "marker-env");
        let resolved = OrgSecrets::with_root(root.path()).resolve("acme", &name);

        let err = resolved.expect_err("no file, no environment fallback");
        assert!(matches!(err, OrgSecretError::NotFound { .. }));
        let text = err.to_string();
        assert!(text.contains("acme") && text.contains(name.as_str()));
        assert!(!text.contains("marker-env"));
        assert!(!text.contains(&root.path().display().to_string()));
    }

    #[test]
    fn org_secret_refuses_an_org_that_is_not_one_plain_segment() {
        let root = TempRoot::new();
        org_file(&root, "acme", "pw", "marker");
        let orgs = OrgSecrets::with_root(root.path());
        let name = SecretName::parse("pw").expect("valid");
        for org in ["", "..", "a/b", "acme.x", "stair", "stream", "../acme"] {
            assert!(
                matches!(
                    orgs.resolve(org, &name),
                    Err(OrgSecretError::InvalidOrg { .. })
                ),
                "{org:?} was accepted"
            );
        }
    }

    #[test]
    fn org_secret_deployment_secrets_still_resolve_from_the_root() {
        let root = TempRoot::new();
        std::fs::write(root.path().join("control-token"), "marker-token").expect("token");
        let secrets = SecretSource::with_root(root.path());

        let token = secrets
            .resolve(&SecretName::parse("control-token").expect("valid"))
            .expect("deployment secret");

        assert_eq!(token.expose(), "marker-token");
    }

    #[test]
    fn secret_name_rejects_dotdot_in_the_middle() {
        assert!(matches!(
            SecretName::parse("foo..bar"),
            Err(SecretError::InvalidName)
        ));
    }

    #[test]
    fn literal_refuses_serialize_and_deserialize() {
        let literal = SecretRef::Literal(Secret::new("pw".to_string()));
        assert!(serde_json::to_string(&literal).is_err());

        let err = serde_json::from_str::<SecretRef>(r#"{"Literal":"pw"}"#).unwrap_err();
        assert!(
            err.to_string().contains("Named") || err.to_string().contains("unknown variant"),
            "deserialize must reject Literal, got {err}"
        );
    }

    #[test]
    fn resolve_prefers_env_over_file() {
        let root = TempRoot::new();
        let name = unique_name("ENVFIRST");
        let _env = EnvGuard::set(name.as_str(), "from-env");
        std::fs::write(root.path().join(name.as_str()), "from-file\n").expect("write");
        let source = SecretSource::with_root(root.path());
        let got = source.resolve(&name).expect("resolve");
        assert_eq!(got.expose(), "from-env");
    }

    #[test]
    fn resolve_trims_trailing_whitespace_from_file() {
        let root = TempRoot::new();
        let name = unique_name("TRIM");
        std::fs::write(root.path().join(name.as_str()), "secret-value\n").expect("write");
        let source = SecretSource::with_root(root.path());
        let got = source.resolve(&name).expect("resolve");
        assert_eq!(got.expose(), "secret-value");
    }

    #[test]
    fn resolve_absent_is_not_found() {
        let root = TempRoot::new();
        let name = unique_name("ABSENT");
        let source = SecretSource::with_root(root.path());
        let err = source.resolve(&name).expect_err("absent");
        assert!(
            matches!(err, SecretError::NotFound { name: ref n } if n == &name),
            "got {err:?}"
        );
    }

    #[test]
    fn resolve_directory_is_unreadable() {
        let root = TempRoot::new();
        let name = unique_name("DIR");
        std::fs::create_dir(root.path().join(name.as_str())).expect("dir");
        let source = SecretSource::with_root(root.path());
        let err = source.resolve(&name).expect_err("directory");
        assert!(
            matches!(err, SecretError::Unreadable { name: ref n, .. } if n == &name),
            "got {err:?}"
        );
    }

    #[test]
    fn with_root_is_honoured_and_does_not_read_run_secrets() {
        let root = TempRoot::new();
        let name = unique_name("ROOT");
        std::fs::write(root.path().join(name.as_str()), "from-root").expect("write");
        let source = SecretSource::with_root(root.path());
        let got = source.resolve(&name).expect("resolve");
        assert_eq!(got.expose(), "from-root");
        assert_ne!(source.root, PathBuf::from("/run/secrets"));
    }

    #[test]
    fn both_sources_warns_once() {
        let root = TempRoot::new();
        let name = unique_name("BOTH");
        let _env = EnvGuard::set(name.as_str(), "from-env");
        std::fs::write(root.path().join(name.as_str()), "from-file").expect("write");
        let source = SecretSource::with_root(root.path());

        let count = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(WarnCount(Arc::clone(&count)));
        tracing::subscriber::with_default(subscriber, || {
            let first = source.resolve(&name).expect("first");
            let second = source.resolve(&name).expect("second");
            assert_eq!(first.expose(), "from-env");
            assert_eq!(second.expose(), "from-env");
        });
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn secret_error_display_does_not_contain_secret_value() {
        let name = SecretName::parse("KAFKA_SASL").expect("valid");
        let not_found = SecretError::NotFound { name: name.clone() };
        assert!(!not_found.to_string().contains("super-secret"));
        assert!(not_found.to_string().contains("KAFKA_SASL"));
        let unreadable = SecretError::Unreadable {
            name,
            source: io::Error::new(io::ErrorKind::PermissionDenied, "super-secret"),
        };
        assert_eq!(unreadable.to_string(), "secret `KAFKA_SASL` is unreadable");
    }
}

#[cfg(all(test, feature = "crypto"))]
mod crypto_tests {
    use super::*;

    const KEY_B64: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_BYTES: &[u8] = b"YELLOW SUBMARINEYELLOW SUBMARINE";

    #[test]
    fn secret_key_redacts_debug_and_display() {
        let key = SecretKey::from_secret(Secret::new(KEY_B64.to_string())).expect("valid key");
        let debug = format!("{key:?}");
        let display = format!("{key}");
        assert_eq!(debug, "[32 bytes REDACTED]");
        assert_eq!(display, "[32 bytes REDACTED]");
        assert!(!debug.contains("YELLOW"));
        assert!(!display.contains("YELLOW"));
        assert!(!debug.contains(KEY_B64));
        assert!(!display.contains(KEY_B64));
    }

    #[test]
    fn secret_key_parses_44_char_base64_to_32_bytes() {
        assert_eq!(KEY_B64.len(), 44);
        let key = SecretKey::from_secret(Secret::new(KEY_B64.to_string())).expect("valid key");
        assert_eq!(key.as_bytes().len(), 32);
        assert_eq!(key.as_bytes(), KEY_BYTES);
    }

    #[test]
    fn secret_key_wrong_length_display_contains_no_material() {
        let encoded = "TEVBSzE2QllURVMhISEhIQ==";
        assert_eq!(encoded.len(), 24);
        let err = SecretKey::from_secret(Secret::new(encoded.to_string())).expect_err("16 bytes");
        assert!(matches!(
            err,
            KeyError::WrongLength {
                expected: 32,
                found: 16
            }
        ));
        let msg = err.to_string();
        assert!(!msg.contains(encoded));
        assert!(!msg.contains("LEAK"));
        assert!(!msg.contains("YELLOW"));
    }

    #[test]
    fn secret_key_not_base64_display_contains_no_material() {
        let encoded = "not-base64-LEAKME-value!!!";
        let err = SecretKey::from_secret(Secret::new(encoded.to_string())).expect_err("not base64");
        assert!(matches!(err, KeyError::NotBase64));
        let msg = err.to_string();
        assert!(!msg.contains(encoded));
        assert!(!msg.contains("LEAKME"));
    }

    #[test]
    fn secret_key_rejects_unpadded_base64() {
        let unpadded = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        assert_eq!(unpadded.len(), 43);
        let err = SecretKey::from_secret(Secret::new(unpadded.to_string())).expect_err("unpadded");
        assert!(matches!(err, KeyError::NotBase64));
    }
}
