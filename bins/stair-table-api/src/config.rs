// SPDX-License-Identifier: Apache-2.0
//! `STAIR_TABLE_API_*` environment (REST design § 7). A value that does not
//! parse fails startup.

use std::env;
use std::ffi::OsStr;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::Duration;

use stair_files::{FileSettings, SettingsError};
use stair_table::{Bounds, OrgId, Principal, SourceId};

use crate::org_config::AdminToken;
use crate::rest::run_log::is_source;
use crate::seal::{SealKey, seal};

const LISTEN: &str = "STAIR_TABLE_API_LISTEN";
const LAKE_FRONT_LISTEN: &str = "STAIR_LAKE_FRONT_LISTEN";
const CONTROLLER_URL: &str = "STAIR_TABLE_API_CONTROLLER_URL";
const DIRECTORY_TTL_SECS: &str = "STAIR_TABLE_API_DIRECTORY_TTL_SECS";
const DIRECTORY_STALE_SECS: &str = "STAIR_TABLE_API_DIRECTORY_STALE_SECS";
const MAX_URL_BYTES: &str = "STAIR_TABLE_API_MAX_URL_BYTES";
const MAX_SQL_BYTES: &str = "STAIR_TABLE_API_MAX_SQL_BYTES";
const MAX_BODY_BYTES: &str = "STAIR_TABLE_API_MAX_BODY_BYTES";
const MAX_BODY_ROWS: &str = "STAIR_TABLE_API_MAX_BODY_ROWS";
const MAX_ROWS: &str = "STAIR_TABLE_API_MAX_ROWS";
const MAX_RESULT_BYTES: &str = "STAIR_TABLE_API_MAX_RESULT_BYTES";
const FLIGHT_STATEMENTS_PER_ORG: &str = "STAIR_TABLE_API_FLIGHT_STATEMENTS_PER_ORG";
const ADMIN_TOKEN: &str = "STAIR_TABLE_API_ADMIN_TOKEN";
const ORG_URL: &str = "STAIR_TABLE_API_ORG_URL";
const APPLY_TIMEOUT_SECS: &str = "STAIR_APPLY_TIMEOUT_SECS";
const DEFAULT_APPLY_TIMEOUT_SECS: u64 = 60;
const MAX_APPLY_TIMEOUT_SECS: u64 = 3600;
/// What the forward to the integration layer waits beyond the apply timeout: The integration layer's create runs an apply
/// through this process (P14.6 program § integrations_forward.rs, review finding 12).
const INTEGRATIONS_FORWARD_GRACE: Duration = Duration::from_secs(30);
const CLI_DEVICE_URL: &str = "STAIR_AUTHN_CLI_DEVICE_URL";
const CLI_TOKEN_URL: &str = "STAIR_AUTHN_CLI_TOKEN_URL";
const CLI_CLIENT_ID: &str = "STAIR_AUTHN_CLI_CLIENT_ID";
const MAX_IN_LIST: &str = "STAIR_TABLE_API_MAX_IN_LIST";
const FILES_MAX_BYTES: &str = "STAIR_TABLE_API_FILES_MAX_BYTES";
const FILES_REGISTER_WINDOW_SECS: &str = "STAIR_TABLE_API_FILES_REGISTER_WINDOW_SECS";
const FILES_UPLOAD_URL_SECS: &str = "STAIR_TABLE_API_FILES_UPLOAD_URL_SECS";
const FILES_DOWNLOAD_URL_SECS: &str = "STAIR_TABLE_API_FILES_DOWNLOAD_URL_SECS";
const FILES_DOWNLOAD_URL_MAX_SECS: &str = "STAIR_TABLE_API_FILES_DOWNLOAD_URL_MAX_SECS";
const FILES_PENDING_CAP: &str = "STAIR_TABLE_API_FILES_PENDING_CAP";
const INTEGRATIONS_SOURCES_URL: &str = "STAIR_INTEGRATIONS_SOURCES_URL";
const INTEGRATIONS_SEAL_KEY: &str = "STAIR_INTEGRATIONS_SEAL_KEY";
const INTEGRATIONS_EGRESS_SERVICE: &str = "STAIR_INTEGRATIONS_EGRESS_SERVICE";

/// The one value that enforces and describes (§ 7).
#[derive(Clone)]
pub struct Limits {
    pub bounds: Bounds,
    pub max_url_bytes: usize,
    pub max_sql_bytes: usize,
    pub max_body_bytes: usize,
    pub max_body_rows: usize,
    /// Fixed by R17 § 2.
    pub max_depth: u8,
}

impl Default for Limits {
    fn default() -> Self {
        // shortcut: unmeasured (Q94), replace when S46 measures it
        Self {
            bounds: Bounds::default(),
            max_url_bytes: 8_192,
            // shortcut: unmeasured (Q94), replace when S46 measures it
            max_sql_bytes: 8_192,
            max_body_bytes: 1024 * 1024,
            max_body_rows: 1_000,
            max_depth: 3,
        }
    }
}

pub struct Config {
    pub listen: SocketAddr,
    pub controller_url: String,
    pub directory_ttl: Duration,
    /// How old an entry may be and still serve while the controller is unreachable (D-CT71).
    pub directory_stale: Duration,
    pub limits: Limits,
    /// The deadline of every org call; apply is the longest (A3-D2).
    pub apply_timeout: Duration,
    /// Phase 15 limits. Parsed and validated whether or not the instance files flag is on.
    pub files: FileSettings,
    /// The org service and the admin token. `serve` mounts the org config routes when the org
    /// URL is set under `enforce`, and only with a token under `off` (OC-L2, PD11).
    pub admin: Option<Admin>,
    /// What `stair login` needs to sign a person in; `None` leaves `/v1/login-config` unmounted.
    pub cli_login: Option<CliLogin>,
    /// The integration layer's source API and seal key (P14.6 E4). `None`: every source route answers
    /// `sources_need_integrations`.
    pub integrations_sources: Option<IntegrationSources>,
    /// The service name of the integration layer's egress, whose deployment-wide token posts `webhook` log
    /// entries (P21.1 D6, PD6). `None`: nobody may.
    pub integrations_egress_service: Option<String>,
    /// Where the Lake front listens (P13.13 D4). `None`: no front.
    pub lake_front_listen: Option<SocketAddr>,
}

/// `STAIR_INTEGRATIONS_SOURCES_URL` and `STAIR_INTEGRATIONS_SEAL_KEY`, set together or not at all.
#[derive(Clone)]
pub struct IntegrationSources {
    pub url: reqwest::Url,
    pub seal_key: SealKey,
}

/// The issuer's RFC 8628 endpoints and the public client id the CLI signs in with.
pub struct CliLogin {
    pub device_url: String,
    pub token_url: String,
    pub client_id: String,
}

pub struct Admin {
    pub token: Option<AdminToken>,
    pub org_url: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("{0} is required")]
    Missing(&'static str),
    #[error("{0} does not parse")]
    Invalid(&'static str),
    #[error("{DIRECTORY_STALE_SECS} is below {DIRECTORY_TTL_SECS}")]
    StaleBelowTtl,
    #[error("{ADMIN_TOKEN} is under 32 bytes")]
    TokenTooShort,
    #[error("STAIR_AUTHN_JWKS_URL and STAIR_AUTHN_DELEGATED_JWKS_URL must use https")]
    JwksNotHttps,
    #[error("the four STAIR_AUTHN_DELEGATED_* variables are all set or all unset")]
    DelegatedPartial,
    #[error("the delegated issuer and audience equal the primary's")]
    DelegatedSameFamily,
    #[error("{ADMIN_TOKEN} must not contain '.' under enforce")]
    AdminTokenHasDot,
    #[error("{INTEGRATIONS_SOURCES_URL} and {INTEGRATIONS_SEAL_KEY} are both set or both unset")]
    IntegrationSourcesPartial,
    #[error(transparent)]
    Files(#[from] SettingsError),
}

impl Config {
    /// `INTEGRATIONS_FORWARD_TIMEOUT`: the apply timeout plus 30 s.
    pub fn integrations_forward_timeout(&self) -> Duration {
        self.apply_timeout + INTEGRATIONS_FORWARD_GRACE
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        let defaults = Limits::default();
        let mut bounds = defaults.bounds;
        bounds.max_rows = parsed(MAX_ROWS, bounds.max_rows)?;
        bounds.max_in_list = parsed(MAX_IN_LIST, bounds.max_in_list)?;
        bounds.max_result_bytes = parsed(MAX_RESULT_BYTES, bounds.max_result_bytes)?;
        bounds.flight_statements_per_org =
            parsed(FLIGHT_STATEMENTS_PER_ORG, bounds.flight_statements_per_org)?;
        let directory_ttl = Duration::from_secs(parsed(DIRECTORY_TTL_SECS, 5)?);
        let directory_stale = Duration::from_secs(parsed(DIRECTORY_STALE_SECS, 300)?);
        let directory_stale = stale_bound(directory_ttl, directory_stale)?;
        Ok(Self {
            // Loopback until the auth project adds the auth layer (U-2).
            listen: parsed(LISTEN, SocketAddr::from(([127, 0, 0, 1], 8080)))?,
            controller_url: env::var(CONTROLLER_URL)
                .map_err(|_| ConfigError::Missing(CONTROLLER_URL))?,
            // shortcut: unmeasured, replace when a controller load test sizes it
            directory_ttl,
            directory_stale,
            limits: Limits {
                bounds,
                max_url_bytes: parsed(MAX_URL_BYTES, defaults.max_url_bytes)?,
                max_sql_bytes: parsed(MAX_SQL_BYTES, defaults.max_sql_bytes)?,
                max_body_bytes: parsed(MAX_BODY_BYTES, defaults.max_body_bytes)?,
                max_body_rows: parsed(MAX_BODY_ROWS, defaults.max_body_rows)?,
                max_depth: defaults.max_depth,
            },
            apply_timeout: apply_timeout(env::var(APPLY_TIMEOUT_SECS).ok().as_deref())?,
            files: files_from_env()?,
            admin: admin_from_env()?,
            cli_login: cli_login_from_env()?,
            integrations_sources: integrations_sources(
                env::var(INTEGRATIONS_SOURCES_URL).ok().as_deref(),
                env::var(INTEGRATIONS_SEAL_KEY).ok().as_deref(),
            )?,
            integrations_egress_service: egress_service(
                env::var_os(INTEGRATIONS_EGRESS_SERVICE).as_deref(),
            )?,
            lake_front_listen: lake_front_listen(env::var_os(LAKE_FRONT_LISTEN).as_deref())?,
        })
    }
}

/// The defaults, lowered or kept by the environment; a value the design forbids fails startup.
fn files_from_env() -> Result<FileSettings, ConfigError> {
    let defaults = FileSettings::default();
    let secs = |key, default: Duration| parsed(key, default.as_secs()).map(Duration::from_secs);
    Ok(FileSettings {
        max_file_bytes: parsed(FILES_MAX_BYTES, defaults.max_file_bytes)?,
        register_window: secs(FILES_REGISTER_WINDOW_SECS, defaults.register_window)?,
        upload_url_ttl: secs(FILES_UPLOAD_URL_SECS, defaults.upload_url_ttl)?,
        download_url_ttl: secs(FILES_DOWNLOAD_URL_SECS, defaults.download_url_ttl)?,
        download_url_max: secs(FILES_DOWNLOAD_URL_MAX_SECS, defaults.download_url_max)?,
        pending_cap: parsed(FILES_PENDING_CAP, defaults.pending_cap)?,
    }
    .validated()?)
}

fn admin_from_env() -> Result<Option<Admin>, ConfigError> {
    let token = match env::var(ADMIN_TOKEN) {
        Ok(secret) => Some(AdminToken::new(&secret).map_err(|_| ConfigError::TokenTooShort)?),
        Err(env::VarError::NotPresent) => None,
        Err(env::VarError::NotUnicode(_)) => return Err(ConfigError::Invalid(ADMIN_TOKEN)),
    };
    let org_url = match env::var(ORG_URL) {
        Ok(url) => url,
        Err(env::VarError::NotPresent) if token.is_none() => return Ok(None),
        Err(_) => return Err(ConfigError::Missing(ORG_URL)),
    };
    Ok(Some(Admin { token, org_url }))
}

/// All three variables or none; a half-set trio would hand the CLI a login that cannot finish.
fn cli_login_from_env() -> Result<Option<CliLogin>, ConfigError> {
    let read = |key: &'static str| match env::var(key) {
        Ok(value) if !value.is_empty() => Ok(Some(value)),
        Ok(_) | Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::Invalid(key)),
    };
    let (device_url, token_url, client_id) = (
        read(CLI_DEVICE_URL)?,
        read(CLI_TOKEN_URL)?,
        read(CLI_CLIENT_ID)?,
    );
    let (Some(device_url), Some(token_url), Some(client_id)) = (device_url, token_url, client_id)
    else {
        return match env::var_os(CLI_DEVICE_URL)
            .or_else(|| env::var_os(CLI_TOKEN_URL))
            .or_else(|| env::var_os(CLI_CLIENT_ID))
        {
            None => Ok(None),
            Some(_) => Err(ConfigError::Missing(
                "STAIR_AUTHN_CLI_DEVICE_URL, STAIR_AUTHN_CLI_TOKEN_URL and STAIR_AUTHN_CLI_CLIENT_ID together",
            )),
        };
    };
    for (key, url) in [(CLI_DEVICE_URL, &device_url), (CLI_TOKEN_URL, &token_url)] {
        if !url.starts_with("https://") {
            return Err(ConfigError::Invalid(key));
        }
    }
    Ok(Some(CliLogin {
        device_url,
        token_url,
        client_id,
    }))
}

/// Both settings or neither (architecture E4): one alone refuses to start. The key is base64url
/// of the integration layer's 32-byte X25519 public key.
fn integrations_sources(
    url: Option<&str>,
    key: Option<&str>,
) -> Result<Option<IntegrationSources>, ConfigError> {
    match (
        url.filter(|url| !url.is_empty()),
        key.filter(|key| !key.is_empty()),
    ) {
        (None, None) => Ok(None),
        (Some(url), Some(key)) => {
            let url = url
                .parse()
                .map_err(|_| ConfigError::Invalid(INTEGRATIONS_SOURCES_URL))?;
            let seal_key =
                SealKey::parse(key).ok_or(ConfigError::Invalid(INTEGRATIONS_SEAL_KEY))?;
            // A low-order key parses but never seals: fail start-up, not the first create.
            let probe = SourceId::parse("startupprobe")
                .ok_or(ConfigError::Invalid(INTEGRATIONS_SEAL_KEY))?;
            seal(&seal_key, &OrgId::new("startup"), &probe, "probe")
                .map_err(|_| ConfigError::Invalid(INTEGRATIONS_SEAL_KEY))?;
            Ok(Some(IntegrationSources { url, seal_key }))
        }
        _ => Err(ConfigError::IntegrationSourcesPartial),
    }
}

/// Unset or empty is none. A value that is no service name, or names a source, refuses to start.
fn egress_service(raw: Option<&OsStr>) -> Result<Option<String>, ConfigError> {
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    raw.to_str()
        .filter(|name| Principal::service(name, false).is_some_and(|egress| !is_source(&egress)))
        .map(|name| Some(name.to_owned()))
        .ok_or(ConfigError::Invalid(INTEGRATIONS_EGRESS_SERVICE))
}

/// Unset or empty is off. A value that is no socket address refuses to start.
fn lake_front_listen(raw: Option<&OsStr>) -> Result<Option<SocketAddr>, ConfigError> {
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    raw.to_str()
        .and_then(|address| address.parse().ok())
        .map(Some)
        .ok_or(ConfigError::Invalid(LAKE_FRONT_LISTEN))
}

/// A positive whole number of seconds, at most an hour: a larger value breaks the
/// `grpc-timeout` header at run time.
fn apply_timeout(raw: Option<&str>) -> Result<Duration, ConfigError> {
    let secs = match raw {
        None => DEFAULT_APPLY_TIMEOUT_SECS,
        Some(raw) => raw
            .parse()
            .map_err(|_| ConfigError::Invalid(APPLY_TIMEOUT_SECS))?,
    };
    if !(1..=MAX_APPLY_TIMEOUT_SECS).contains(&secs) {
        return Err(ConfigError::Invalid(APPLY_TIMEOUT_SECS));
    }
    Ok(Duration::from_secs(secs))
}

fn stale_bound(ttl: Duration, stale: Duration) -> Result<Duration, ConfigError> {
    if stale < ttl {
        return Err(ConfigError::StaleBelowTtl);
    }
    Ok(stale)
}

fn parsed<T: FromStr>(key: &'static str, default: T) -> Result<T, ConfigError> {
    match env::var(key) {
        Ok(value) => value.parse().map_err(|_| ConfigError::Invalid(key)),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::Invalid(key)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stale_bound_below_the_ttl_is_refused() {
        let secs = Duration::from_secs;
        assert!(matches!(
            stale_bound(secs(10), secs(9)),
            Err(ConfigError::StaleBelowTtl)
        ));
        assert_eq!(stale_bound(secs(10), secs(10)).unwrap(), secs(10));
    }

    /// V18: one of the two settings alone refuses to start; both or neither start.
    #[test]
    fn v18_integrations_sources_needs_both_settings() {
        let key = "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE";
        let url = "https://integrations.internal:8443";
        for (url, key) in [(Some(url), None), (None, Some(key)), (Some(url), Some(""))] {
            assert!(
                matches!(
                    integrations_sources(url, key),
                    Err(ConfigError::IntegrationSourcesPartial)
                ),
                "{url:?} {key:?}"
            );
        }
        assert!(integrations_sources(None, None).unwrap().is_none());
        assert!(
            integrations_sources(Some(url), Some(key))
                .unwrap()
                .is_some()
        );
        assert!(matches!(
            integrations_sources(Some(url), Some("short")),
            Err(ConfigError::Invalid(INTEGRATIONS_SEAL_KEY))
        ));
        assert!(matches!(
            integrations_sources(Some("not a url"), Some(key)),
            Err(ConfigError::Invalid(INTEGRATIONS_SOURCES_URL))
        ));
    }

    /// An all-zero X25519 key is low order: start-up refuses it.
    #[test]
    fn a_low_order_seal_key_fails_start_up() {
        let zero = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        assert!(matches!(
            integrations_sources(Some("https://integrations.internal"), Some(zero)),
            Err(ConfigError::Invalid(INTEGRATIONS_SEAL_KEY))
        ));
    }

    #[test]
    fn runlog_the_egress_setting_refuses_a_bad_name_and_a_source() {
        let read = |raw: &str| egress_service(Some(OsStr::new(raw)));
        assert_eq!(egress_service(None).unwrap(), None);
        assert_eq!(read("").unwrap(), None);
        assert_eq!(
            read("integrations").unwrap().as_deref(),
            Some("integrations")
        );
        for bad in ["src-abc", "admin", "or bit", "service:integrations"] {
            let error = read(bad).expect_err(bad);
            assert!(
                error.to_string().contains(INTEGRATIONS_EGRESS_SERVICE),
                "{bad}"
            );
        }
    }

    #[test]
    fn p1313_the_lake_front_is_off_without_an_address() {
        let read = |raw: &str| lake_front_listen(Some(OsStr::new(raw)));
        assert_eq!(lake_front_listen(None).unwrap(), None);
        assert_eq!(read("").unwrap(), None);
        assert_eq!(
            read("0.0.0.0:5433").unwrap(),
            Some(SocketAddr::from(([0, 0, 0, 0], 5433)))
        );
        for bad in ["5433", "front:5433", "0.0.0.0"] {
            let error = read(bad).expect_err(bad);
            assert!(error.to_string().contains(LAKE_FRONT_LISTEN), "{bad}");
        }
    }

    #[test]
    fn apply_timeout_accepts_one_to_3600_and_defaults_to_60() {
        let secs = Duration::from_secs;
        assert_eq!(apply_timeout(None).unwrap(), secs(60));
        assert_eq!(apply_timeout(Some("120")).unwrap(), secs(120));
        assert_eq!(apply_timeout(Some("3600")).unwrap(), secs(3600));
        for bad in ["0", "abc", "3601", "-1", ""] {
            let error = apply_timeout(Some(bad)).unwrap_err();
            assert!(error.to_string().contains(APPLY_TIMEOUT_SECS), "{bad}");
        }
    }
}
