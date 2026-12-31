// SPDX-License-Identifier: Apache-2.0
//! Lake and storage configuration (P13.7 A1-D1, A1-D8). One `STAIR_S3_*` set resolves, before the
//! Tokio runtime starts, into a [`LakePlan`] and into the PgLog and Iceberg variables the roles
//! already read. Nothing here spawns a process or opens a connection; SC2 and later tickets act on
//! the plan. A secret value never reaches an error message or a `Debug` output.

use std::io;
use std::path::PathBuf;

use stair_bridge::Secret;

const LAKE: &str = "STAIR_LAKE";
const BUCKET: &str = "STAIR_S3_BUCKET";
const PREFIX: &str = "STAIR_S3_PREFIX";
const ENDPOINT: &str = "STAIR_S3_ENDPOINT";
const REGION: &str = "STAIR_S3_REGION";
const PATH_STYLE: &str = "STAIR_S3_PATH_STYLE";
const ACCESS_KEY_ID: &str = "STAIR_S3_ACCESS_KEY_ID";
const SECRET_ACCESS_KEY: &str = "STAIR_S3_SECRET_ACCESS_KEY";
const SECRET_ACCESS_KEY_FILE: &str = "STAIR_S3_SECRET_ACCESS_KEY_FILE";
const STS: &str = "STAIR_S3_STS";
const STS_ROLE_ARN: &str = "STAIR_S3_STS_ROLE_ARN";
const ICEBERG_URI: &str = "STAIR_ICEBERG_URI";
const LAKEKEEPER_PG_URL: &str = "STAIR_LAKEKEEPER_PG_URL";
const LAKEKEEPER_ENCRYPTION_KEY_FILE: &str = "STAIR_LAKEKEEPER_ENCRYPTION_KEY_FILE";
const LAKEKEEPER_ACCEPT_TERMS: &str = "STAIR_LAKEKEEPER_ACCEPT_TERMS";
const LAKEKEEPER_BIN: &str = "STAIR_LAKEKEEPER_BIN";

const DEFAULT_PREFIX: &str = "stair/";
/// The region the quick-start object store reports; an endpoint without a region gets it.
const DEFAULT_ENDPOINT_REGION: &str = "us-east-1";
/// The role the quick-start SeaweedFS `iam.json` defines; used only with an endpoint.
const DEFAULT_ENDPOINT_ROLE_ARN: &str = "arn:aws:iam::role/LakekeeperRole";
const DEFAULT_LAKEKEEPER_BIN: &str = "/usr/local/bin/lakekeeper";
const INTERNAL_CATALOG_URI: &str = "http://127.0.0.1:8181/catalog";
const WAREHOUSE_NAME: &str = "stair";

#[derive(Debug, thiserror::Error)]
pub(crate) enum LakeConfigError {
    #[error("`{0}` is not set")]
    Missing(&'static str),
    #[error("`{key}` is invalid: {reason}")]
    Invalid {
        key: &'static str,
        reason: &'static str,
    },
    #[error("`{key}` names a file that cannot be read: {source}")]
    Unreadable {
        key: &'static str,
        source: io::Error,
    },
}

/// The S3 settings every consumer reads (A1-D8).
#[derive(Debug)]
pub(crate) struct Storage {
    pub bucket: String,
    /// Ends with `/` (or is empty).
    pub prefix: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub path_style: bool,
    pub keys: Option<StaticKeys>,
}

#[derive(Debug)]
pub(crate) struct StaticKeys {
    pub access_key_id: Secret<String>,
    pub secret_access_key: Secret<String>,
}

/// What `stair-server all` runs for Lake (A1-D1).
#[derive(Debug)]
pub(crate) enum LakePlan {
    Off,
    /// An operator-run catalog; Lakekeeper is never started.
    External {
        uri: String,
        storage: Storage,
    },
    Internal(Box<Internal>),
}

/// Lakekeeper started and supervised by this process.
#[derive(Debug)]

pub(crate) struct Internal {
    pub storage: Storage,
    /// `None` when `STAIR_S3_STS=off`: Lakekeeper vends nothing and the Iceberg client uses the static keys.
    pub sts_role_arn: Option<String>,
    /// `None` until SC3 derives the default from the catalog URL.
    pub lakekeeper_pg_url: Option<Secret<String>>,
    pub encryption_key_file: Option<PathBuf>,
    pub accept_terms: bool,
    pub lakekeeper_bin: PathBuf,
}

/// The `POST /management/v1/warehouse` body, field for field (A1-D8).
#[derive(Debug)]
pub(crate) struct Warehouse {
    pub name: &'static str,
    pub flavor: &'static str,
    pub bucket: String,
    pub key_prefix: String,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub path_style_access: bool,
    pub sts_enabled: bool,
    pub sts_role_arn: Option<String>,
    pub credentials: StaticKeys,
}

impl LakePlan {
    /// The process-environment resolution `stair-server` uses.
    pub(crate) fn from_env() -> Result<Self, LakeConfigError> {
        Self::resolve(
            |key| std::env::var(key).ok(),
            |path| std::fs::read_to_string(path),
        )
    }

    /// `get` reads a variable; `read` reads a secret file. A blank value counts as unset.
    pub(crate) fn resolve(
        get: impl Fn(&str) -> Option<String>,
        read: impl Fn(&str) -> io::Result<String>,
    ) -> Result<Self, LakeConfigError> {
        let var = |key: &str| get(key).filter(|value| !value.trim().is_empty());
        match var(LAKE).as_deref() {
            None | Some("off") => return Ok(Self::Off),
            Some("on") => {}
            Some(_) => return Err(invalid(LAKE, "expected `on` or `off`")),
        }
        let storage = storage(&var, &read)?;
        if let Some(uri) = var(ICEBERG_URI) {
            return Ok(Self::External { uri, storage });
        }
        let sts_role_arn = match var(STS).as_deref() {
            None | Some("on") => Some(match (var(STS_ROLE_ARN), &storage.endpoint) {
                (Some(arn), _) => arn,
                (None, Some(_)) => DEFAULT_ENDPOINT_ROLE_ARN.to_owned(),
                (None, None) => return Err(LakeConfigError::Missing(STS_ROLE_ARN)),
            }),
            Some("off") => None,
            Some(_) => return Err(invalid(STS, "expected `on` or `off`")),
        };
        if storage.keys.is_none() {
            return Err(LakeConfigError::Missing(ACCESS_KEY_ID));
        }
        Ok(Self::Internal(Box::new(Internal {
            storage,
            sts_role_arn,
            lakekeeper_pg_url: var(LAKEKEEPER_PG_URL).map(Secret::new),
            encryption_key_file: var(LAKEKEEPER_ENCRYPTION_KEY_FILE).map(PathBuf::from),
            accept_terms: flag(&var, LAKEKEEPER_ACCEPT_TERMS)?.unwrap_or(false),
            lakekeeper_bin: PathBuf::from(
                var(LAKEKEEPER_BIN).unwrap_or_else(|| DEFAULT_LAKEKEEPER_BIN.to_owned()),
            ),
        })))
    }

    /// The PgLog and Iceberg variables this plan fills where the operator set none.
    pub(crate) fn env_defaults(&self) -> Vec<(&'static str, String)> {
        let (storage, uri, warehouse) = match self {
            Self::Off => return Vec::new(),
            Self::External { uri, storage } => (storage, uri.as_str(), None),
            Self::Internal(internal) => (
                &internal.storage,
                INTERNAL_CATALOG_URI,
                Some(WAREHOUSE_NAME),
            ),
        };
        let mut fills = vec![
            ("STAIR_PGLOG_BUCKET", storage.bucket.clone()),
            ("STAIR_PGLOG_PREFIX", format!("{}pglog", storage.prefix)),
            ("STAIR_PGLOG_PATH_STYLE", storage.path_style.to_string()),
            ("STAIR_ICEBERG_URI", uri.to_owned()),
        ];
        let optional = [
            ("STAIR_PGLOG_REGION", &storage.region),
            ("STAIR_PGLOG_ENDPOINT", &storage.endpoint),
            ("STAIR_ICEBERG_S3_REGION", &storage.region),
            ("STAIR_ICEBERG_S3_ENDPOINT", &storage.endpoint),
        ];
        fills.extend(
            optional
                .into_iter()
                .filter_map(|(key, value)| Some((key, value.clone()?))),
        );
        fills.extend(warehouse.map(|name| ("STAIR_ICEBERG_WAREHOUSE", name.to_owned())));
        if let Some(keys) = &storage.keys {
            fills.push((
                "STAIR_ICEBERG_S3_ACCESS_KEY_ID",
                keys.access_key_id.expose().clone(),
            ));
            fills.push((
                "STAIR_ICEBERG_S3_SECRET_ACCESS_KEY",
                keys.secret_access_key.expose().clone(),
            ));
        }
        fills
    }
}

impl Internal {
    /// The warehouse Lakekeeper creates: STS on unless the role is `None`, static keys as the base credential. SC4 sends it.
    pub(crate) fn warehouse(&self) -> Option<Warehouse> {
        let storage = &self.storage;
        let keys = storage.keys.as_ref()?;
        Some(Warehouse {
            name: WAREHOUSE_NAME,
            flavor: if storage.endpoint.is_some() {
                "s3-compat"
            } else {
                "aws"
            },
            bucket: storage.bucket.clone(),
            key_prefix: format!("{}lake", storage.prefix),
            region: storage.region.clone(),
            endpoint: storage.endpoint.clone(),
            path_style_access: storage.path_style,
            sts_enabled: self.sts_role_arn.is_some(),
            sts_role_arn: self.sts_role_arn.clone(),
            credentials: StaticKeys {
                access_key_id: Secret::new(keys.access_key_id.expose().clone()),
                secret_access_key: Secret::new(keys.secret_access_key.expose().clone()),
            },
        })
    }
}

/// Sets every default whose variable is unset.
///
/// # Safety
///
/// As [`crate::defaults::fill_loopback_defaults`]: no other thread may exist.
pub(crate) unsafe fn fill_env(plan: &LakePlan) {
    for (key, value) in plan.env_defaults() {
        if std::env::var_os(key).is_none() {
            // SAFETY: the caller guarantees a single thread.
            unsafe { std::env::set_var(key, value) };
        }
    }
}

fn invalid(key: &'static str, reason: &'static str) -> LakeConfigError {
    LakeConfigError::Invalid { key, reason }
}

fn flag(
    var: &impl Fn(&str) -> Option<String>,
    key: &'static str,
) -> Result<Option<bool>, LakeConfigError> {
    match var(key).as_deref() {
        None => Ok(None),
        Some("true") => Ok(Some(true)),
        Some("false") => Ok(Some(false)),
        Some(_) => Err(invalid(key, "expected `true` or `false`")),
    }
}

fn storage(
    var: &impl Fn(&str) -> Option<String>,
    read: &impl Fn(&str) -> io::Result<String>,
) -> Result<Storage, LakeConfigError> {
    let bucket = var(BUCKET).ok_or(LakeConfigError::Missing(BUCKET))?;
    let endpoint = var(ENDPOINT);
    let mut prefix = var(PREFIX).unwrap_or_else(|| DEFAULT_PREFIX.to_owned());
    if !prefix.ends_with('/') {
        prefix.push('/');
    }
    let region = match (var(REGION), &endpoint) {
        (Some(region), _) => Some(region),
        (None, Some(_)) => Some(DEFAULT_ENDPOINT_REGION.to_owned()),
        (None, None) => return Err(LakeConfigError::Missing(REGION)),
    };
    let path_style = flag(var, PATH_STYLE)?.unwrap_or(endpoint.is_some());
    Ok(Storage {
        bucket,
        prefix,
        endpoint,
        region,
        path_style,
        keys: static_keys(var, read)?,
    })
}

fn static_keys(
    var: &impl Fn(&str) -> Option<String>,
    read: &impl Fn(&str) -> io::Result<String>,
) -> Result<Option<StaticKeys>, LakeConfigError> {
    let secret = match (var(SECRET_ACCESS_KEY), var(SECRET_ACCESS_KEY_FILE)) {
        (Some(_), Some(_)) => {
            return Err(invalid(
                SECRET_ACCESS_KEY_FILE,
                "set only one of the secret key and its file",
            ));
        }
        (Some(secret), None) => Some(secret),
        (None, Some(path)) => Some(
            read(&path)
                .map_err(|source| LakeConfigError::Unreadable {
                    key: SECRET_ACCESS_KEY_FILE,
                    source,
                })?
                .trim_end()
                .to_owned(),
        ),
        (None, None) => None,
    };
    match (var(ACCESS_KEY_ID), secret) {
        (Some(id), Some(secret)) => Ok(Some(StaticKeys {
            access_key_id: Secret::new(id),
            secret_access_key: Secret::new(secret),
        })),
        (None, None) => Ok(None),
        (Some(_), None) => Err(LakeConfigError::Missing(SECRET_ACCESS_KEY)),
        (None, Some(_)) => Err(LakeConfigError::Missing(ACCESS_KEY_ID)),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    const MARKER: &str = "marker-77c1";

    fn resolve(pairs: &[(&str, &str)]) -> Result<LakePlan, LakeConfigError> {
        let env: BTreeMap<_, _> = pairs.iter().copied().collect();
        LakePlan::resolve(
            |key| env.get(key).map(|value| (*value).to_owned()),
            |path| match path {
                "/keys/secret" => Ok(format!("{MARKER}\n")),
                _ => Err(io::Error::from(io::ErrorKind::NotFound)),
            },
        )
    }

    const SEAWEED: &[(&str, &str)] = &[
        ("STAIR_LAKE", "on"),
        ("STAIR_S3_BUCKET", "lake"),
        ("STAIR_S3_ENDPOINT", "http://seaweed:8333"),
        ("STAIR_S3_ACCESS_KEY_ID", "key-id"),
        ("STAIR_S3_SECRET_ACCESS_KEY", MARKER),
    ];

    fn internal(pairs: &[(&str, &str)]) -> Box<Internal> {
        match resolve(pairs).unwrap() {
            LakePlan::Internal(internal) => internal,
            other => panic!("not internal: {other:?}"),
        }
    }

    /// SC-V1: no `STAIR_LAKE` and no bucket means Lake is off and Lakekeeper never starts.
    #[test]
    fn lake_config_dormant_by_default() {
        assert!(matches!(resolve(&[]).unwrap(), LakePlan::Off));
        assert!(matches!(
            resolve(&[("STAIR_LAKE", "off"), ("STAIR_S3_BUCKET", "b")]).unwrap(),
            LakePlan::Off
        ));
        assert!(resolve(&[("STAIR_LAKE", "yes")]).is_err());
    }

    /// SC-V2.
    #[test]
    fn lake_config_on_without_a_bucket_names_the_bucket_variable() {
        let err = resolve(&[("STAIR_LAKE", "on")]).unwrap_err();
        assert!(err.to_string().contains("STAIR_S3_BUCKET"), "{err}");
        let err = resolve(&[("STAIR_LAKE", "on"), ("STAIR_S3_BUCKET", " ")]).unwrap_err();
        assert!(err.to_string().contains("STAIR_S3_BUCKET"), "{err}");
    }

    /// SC-V3.
    #[test]
    fn lake_config_external_catalog_starts_no_lakekeeper() {
        let mut pairs = SEAWEED.to_vec();
        pairs.push(("STAIR_ICEBERG_URI", "http://catalog:8181/catalog"));
        let LakePlan::External { uri, .. } = resolve(&pairs).unwrap() else {
            panic!("expected an external catalog");
        };
        assert_eq!(uri, "http://catalog:8181/catalog");
    }

    /// SC-V4: PgLog, Iceberg and the warehouse agree on one storage set; no secret in `Debug`.
    #[test]
    fn lake_config_one_storage_set_feeds_every_consumer() {
        let mut pairs = SEAWEED.to_vec();
        pairs.extend([
            ("STAIR_S3_PREFIX", "acme"),
            ("STAIR_S3_REGION", "eu-west-1"),
        ]);
        let plan = resolve(&pairs).unwrap();
        let fills: BTreeMap<_, _> = plan.env_defaults().into_iter().collect();
        assert_eq!(fills["STAIR_PGLOG_BUCKET"], "lake");
        assert_eq!(fills["STAIR_PGLOG_PREFIX"], "acme/pglog");
        assert_eq!(fills["STAIR_PGLOG_ENDPOINT"], "http://seaweed:8333");
        assert_eq!(fills["STAIR_ICEBERG_S3_ENDPOINT"], "http://seaweed:8333");
        assert_eq!(fills["STAIR_PGLOG_REGION"], "eu-west-1");
        assert_eq!(fills["STAIR_ICEBERG_S3_REGION"], "eu-west-1");
        assert_eq!(fills["STAIR_PGLOG_PATH_STYLE"], "true");
        assert_eq!(fills["STAIR_ICEBERG_URI"], "http://127.0.0.1:8181/catalog");
        assert_eq!(fills["STAIR_ICEBERG_WAREHOUSE"], "stair");
        assert_eq!(fills["STAIR_ICEBERG_S3_ACCESS_KEY_ID"], "key-id");

        let LakePlan::Internal(internal) = &plan else {
            panic!("expected internal");
        };
        let warehouse = internal.warehouse().unwrap();
        assert_eq!(warehouse.bucket, "lake");
        assert_eq!(warehouse.key_prefix, "acme/lake");
        assert_eq!(warehouse.endpoint.as_deref(), Some("http://seaweed:8333"));
        assert_eq!(warehouse.region.as_deref(), Some("eu-west-1"));
        assert!(warehouse.path_style_access);
        assert_eq!(warehouse.flavor, "s3-compat");
        assert!(!format!("{plan:?}{warehouse:?}").contains(MARKER));
    }

    #[test]
    fn lake_config_endpoint_defaults_and_secret_file() {
        let seaweed_with_file: Vec<_> = SEAWEED
            .iter()
            .copied()
            .filter(|(key, _)| *key != "STAIR_S3_SECRET_ACCESS_KEY")
            .chain([("STAIR_S3_SECRET_ACCESS_KEY_FILE", "/keys/secret")])
            .collect();
        let plan = internal(&seaweed_with_file);
        assert_eq!(plan.storage.region.as_deref(), Some("us-east-1"));
        let keys = plan.storage.keys.as_ref().unwrap();
        assert_eq!(keys.secret_access_key.expose(), MARKER);

        let both: Vec<_> = seaweed_with_file
            .iter()
            .copied()
            .chain([("STAIR_S3_SECRET_ACCESS_KEY", "x")])
            .collect();
        assert!(resolve(&both).is_err());
        let missing_file = [("STAIR_S3_SECRET_ACCESS_KEY_FILE", "/nope")];
        let err = resolve(&[&SEAWEED[..4], &missing_file[..]].concat()).unwrap_err();
        assert!(!err.to_string().contains(MARKER));
    }

    /// SC-V17.
    #[test]
    fn lake_config_warehouse_has_sts_on_and_needs_a_role_on_aws() {
        let warehouse = internal(SEAWEED).warehouse().unwrap();
        assert!(warehouse.sts_enabled);
        assert_eq!(
            warehouse.sts_role_arn.as_deref(),
            Some("arn:aws:iam::role/LakekeeperRole")
        );

        let aws = [
            ("STAIR_LAKE", "on"),
            ("STAIR_S3_BUCKET", "b"),
            ("STAIR_S3_REGION", "eu-west-1"),
            ("STAIR_S3_ACCESS_KEY_ID", "id"),
            ("STAIR_S3_SECRET_ACCESS_KEY", "s"),
        ];
        let err = resolve(&aws).unwrap_err();
        assert!(err.to_string().contains("STAIR_S3_STS_ROLE_ARN"), "{err}");

        let arn = "arn:aws:iam::123456789012:role/Lk";
        let with_arn = [&aws[..], &[("STAIR_S3_STS_ROLE_ARN", arn)]].concat();
        let warehouse = internal(&with_arn).warehouse().unwrap();
        assert_eq!(warehouse.sts_role_arn.as_deref(), Some(arn));
        assert_eq!(warehouse.flavor, "aws");
        assert!(!warehouse.path_style_access);
    }

    /// SC-V18, lifted by SC6.
    #[test]
    fn lake_config_sts_off_builds_a_warehouse_without_sts() {
        let pairs = [SEAWEED, &[("STAIR_S3_STS", "off")]].concat();
        let warehouse = internal(&pairs).warehouse().unwrap();
        assert!(!warehouse.sts_enabled);
        assert_eq!(warehouse.sts_role_arn, None);
        let pairs = [SEAWEED, &[("STAIR_S3_STS", "maybe")]].concat();
        assert!(resolve(&pairs).is_err());
    }

    #[test]
    fn lake_config_lakekeeper_settings_default_and_parse() {
        let defaults = internal(SEAWEED);
        assert!(!defaults.accept_terms);
        assert_eq!(
            defaults.lakekeeper_bin,
            PathBuf::from("/usr/local/bin/lakekeeper")
        );
        let pairs = [
            SEAWEED,
            &[
                ("STAIR_LAKEKEEPER_ACCEPT_TERMS", "true"),
                ("STAIR_LAKEKEEPER_BIN", "/opt/lk"),
            ],
        ]
        .concat();
        let set = internal(&pairs);
        assert!(set.accept_terms);
        assert_eq!(set.lakekeeper_bin, PathBuf::from("/opt/lk"));
        let pairs = [SEAWEED, &[("STAIR_LAKEKEEPER_ACCEPT_TERMS", "1")]].concat();
        assert!(resolve(&pairs).is_err());
    }
}
