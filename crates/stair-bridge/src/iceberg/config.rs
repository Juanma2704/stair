// SPDX-License-Identifier: Apache-2.0
//! [`IcebergConfig`], auth, S3 storage, and the REST builder prop map.

use std::collections::HashMap;
use std::fmt;

use serde::Deserialize;
use serde::Deserializer;

use super::error::IcebergError;
use super::ids::CatalogName;
#[cfg(test)]
use crate::s3::S3Keys;
pub(super) use crate::s3::S3Storage;
use crate::secret::SecretRef;

const PROP_URI: &str = "uri";
const PROP_WAREHOUSE: &str = "warehouse";
const PROP_TOKEN: &str = "token";
const PROP_CREDENTIAL: &str = "credential";
const PROP_OAUTH2_SERVER_URI: &str = "oauth2-server-uri";
const PROP_SCOPE: &str = "scope";
const PROP_S3_REGION: &str = "s3.region";
const PROP_S3_ENDPOINT: &str = "s3.endpoint";
const PROP_S3_PATH_STYLE: &str = "s3.path-style-access";
const PROP_S3_ACCESS_KEY_ID: &str = "s3.access-key-id";
const PROP_S3_SECRET_ACCESS_KEY: &str = "s3.secret-access-key";

/// Lakekeeper REST catalog connection. Holds no sockets.
///
/// Secret values live in [`SecretRef`] fields and are resolved once at
/// `IcebergCatalog::connect`, never here. [`Debug`] omits every secret-bearing
/// field.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergConfig {
    /// REST catalog URI. Trailing `/` is stripped on construction.
    #[serde(deserialize_with = "deserialize_uri")]
    pub uri: String,
    /// Warehouse name the catalog serves.
    pub warehouse: String,
    /// Crate-local catalog label. Descriptive; not part of identity comparison.
    pub catalog_name: CatalogName,
    /// Catalog authentication.
    pub auth: IcebergAuth,
    /// Object-store settings for Stair-owned access.
    pub storage: S3Storage,
}

fn deserialize_uri<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    let uri = String::deserialize(deserializer)?;
    Ok(normalize_uri(&uri))
}

fn normalize_uri(uri: &str) -> String {
    uri.trim_end_matches('/').to_owned()
}

impl fmt::Debug for IcebergConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergConfig")
            .field("uri", &self.uri)
            .field("warehouse", &self.warehouse)
            .field("catalog_name", &self.catalog_name)
            .field("auth", &self.auth)
            .field("storage", &self.storage)
            .finish()
    }
}

impl IcebergConfig {
    /// Field-wise constructor. Strips trailing `/` from `uri`.
    ///
    /// # Errors
    ///
    /// [`IcebergError::Config`] when `uri` or `warehouse` is empty after
    /// normalization.
    pub fn new(
        uri: impl Into<String>,
        warehouse: impl Into<String>,
        catalog_name: CatalogName,
        auth: IcebergAuth,
        storage: S3Storage,
    ) -> Result<Self, IcebergError> {
        let uri = normalize_uri(&uri.into());
        let warehouse = warehouse.into();
        if uri.is_empty() {
            return Err(IcebergError::config("uri"));
        }
        if warehouse.is_empty() {
            return Err(IcebergError::config("warehouse"));
        }
        Ok(Self {
            uri,
            warehouse,
            catalog_name,
            auth,
            storage,
        })
    }

    /// REST catalog builder properties.
    ///
    /// `auth_secret` is the already-resolved bearer token or OAuth2
    /// `client:secret`. `s3_keys` is the already-resolved access-key pair when
    /// Stair-owned; `None` leaves the ambient credential chain. This function
    /// does not resolve [`SecretRef`].
    pub fn catalog_props(
        &self,
        auth_secret: Option<&str>,
        s3_keys: Option<(&str, &str)>,
    ) -> HashMap<String, String> {
        let mut props = HashMap::new();
        props.insert(PROP_URI.to_owned(), self.uri.clone());
        props.insert(PROP_WAREHOUSE.to_owned(), self.warehouse.clone());
        match &self.auth {
            IcebergAuth::Anonymous => {}
            IcebergAuth::Bearer(_) => {
                if let Some(token) = auth_secret {
                    props.insert(PROP_TOKEN.to_owned(), token.to_owned());
                }
            }
            IcebergAuth::OAuth2 {
                scope, server_uri, ..
            } => {
                if let Some(credential) = auth_secret {
                    props.insert(PROP_CREDENTIAL.to_owned(), credential.to_owned());
                }
                if let Some(scope) = scope {
                    props.insert(PROP_SCOPE.to_owned(), scope.clone());
                }
                if let Some(server_uri) = server_uri {
                    props.insert(PROP_OAUTH2_SERVER_URI.to_owned(), server_uri.clone());
                }
            }
        }
        if let Some(region) = &self.storage.region {
            props.insert(PROP_S3_REGION.to_owned(), region.clone());
        }
        if let Some(endpoint) = &self.storage.endpoint {
            props.insert(PROP_S3_ENDPOINT.to_owned(), endpoint.clone());
        }
        props.insert(
            PROP_S3_PATH_STYLE.to_owned(),
            if self.storage.path_style {
                "true".to_owned()
            } else {
                "false".to_owned()
            },
        );
        if let Some((access_key_id, secret_access_key)) = s3_keys {
            props.insert(PROP_S3_ACCESS_KEY_ID.to_owned(), access_key_id.to_owned());
            props.insert(
                PROP_S3_SECRET_ACCESS_KEY.to_owned(),
                secret_access_key.to_owned(),
            );
        }
        props
    }
}

/// Catalog authentication. Secret values are [`SecretRef`], never literals on
/// the wire.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[non_exhaustive]
pub enum IcebergAuth {
    /// No catalog credentials.
    Anonymous,
    /// Bearer token (`token` prop).
    Bearer(SecretRef),
    /// OAuth2 client credentials (`credential` = `client:secret`).
    OAuth2 {
        /// OAuth2 client credential.
        credential: SecretRef,
        /// Optional token scope.
        #[serde(default)]
        scope: Option<String>,
        /// Optional token endpoint (`oauth2-server-uri`).
        #[serde(default)]
        server_uri: Option<String>,
    },
}

impl fmt::Debug for IcebergAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Anonymous => f.write_str("Anonymous"),
            Self::Bearer(_) => f.debug_tuple("Bearer").finish_non_exhaustive(),
            Self::OAuth2 {
                scope, server_uri, ..
            } => f
                .debug_struct("OAuth2")
                .field("scope", scope)
                .field("server_uri", server_uri)
                .finish_non_exhaustive(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::secret::Secret;

    const FIXTURE_TOKEN: &str = "fixture-bearer-token";
    const FIXTURE_ACCESS_KEY: &str = "AKIAFIXTURE";
    const FIXTURE_SECRET_KEY: &str = "wJalrFIXTURE";

    fn fixture_config() -> IcebergConfig {
        IcebergConfig::new(
            "http://lakekeeper:8181/catalog/",
            "stair-engine-warehouse",
            CatalogName::new("stair-engine"),
            IcebergAuth::Bearer(SecretRef::Literal(Secret::new(FIXTURE_TOKEN.to_owned()))),
            S3Storage {
                region: Some("us-east-1".to_owned()),
                endpoint: Some("http://minio:9000".to_owned()),
                path_style: true,
                credentials: Some(S3Keys {
                    access_key_id: SecretRef::Literal(Secret::new(FIXTURE_ACCESS_KEY.to_owned())),
                    secret_access_key: SecretRef::Literal(Secret::new(
                        FIXTURE_SECRET_KEY.to_owned(),
                    )),
                }),
            },
        )
        .expect("fixture config")
    }

    #[test]
    fn uri_normalize_strips_trailing_slash() {
        let config = IcebergConfig::new(
            "http://lakekeeper:8181/catalog/",
            "wh",
            CatalogName::new("c"),
            IcebergAuth::Anonymous,
            S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
        )
        .expect("new");
        assert_eq!(config.uri, "http://lakekeeper:8181/catalog");

        let clean = IcebergConfig::new(
            "http://lakekeeper:8181/catalog",
            "wh",
            CatalogName::new("c"),
            IcebergAuth::Anonymous,
            S3Storage {
                region: None,
                endpoint: None,
                path_style: false,
                credentials: None,
            },
        )
        .expect("new");
        assert_eq!(clean.uri, "http://lakekeeper:8181/catalog");
    }

    #[test]
    fn catalog_props_golden_map() {
        let config = fixture_config();

        let props = config.catalog_props(
            Some(FIXTURE_TOKEN),
            Some((FIXTURE_ACCESS_KEY, FIXTURE_SECRET_KEY)),
        );

        let expected = HashMap::from([
            (
                PROP_URI.to_owned(),
                "http://lakekeeper:8181/catalog".to_owned(),
            ),
            (
                PROP_WAREHOUSE.to_owned(),
                "stair-engine-warehouse".to_owned(),
            ),
            (PROP_TOKEN.to_owned(), FIXTURE_TOKEN.to_owned()),
            (PROP_S3_REGION.to_owned(), "us-east-1".to_owned()),
            (PROP_S3_ENDPOINT.to_owned(), "http://minio:9000".to_owned()),
            (PROP_S3_PATH_STYLE.to_owned(), "true".to_owned()),
            (
                PROP_S3_ACCESS_KEY_ID.to_owned(),
                FIXTURE_ACCESS_KEY.to_owned(),
            ),
            (
                PROP_S3_SECRET_ACCESS_KEY.to_owned(),
                FIXTURE_SECRET_KEY.to_owned(),
            ),
        ]);
        assert_eq!(props, expected);
    }

    #[test]
    fn debug_and_display_redact_secrets() {
        let config = fixture_config();
        let debug = format!("{config:?}");
        assert!(
            !debug.contains(FIXTURE_TOKEN),
            "Debug leaked token: {debug}"
        );
        assert!(
            !debug.contains(FIXTURE_ACCESS_KEY),
            "Debug leaked access key: {debug}"
        );
        assert!(
            !debug.contains(FIXTURE_SECRET_KEY),
            "Debug leaked secret key: {debug}"
        );

        let errors = [
            IcebergError::config("uri"),
            IcebergError::TableNotFound {
                ident: "ns.t".to_owned(),
            },
            IcebergError::NamespaceNotFound {
                ns: "ns".to_owned(),
            },
            IcebergError::AlreadyExists {
                what: "namespace".to_owned(),
            },
            IcebergError::CommitConflict,
            IcebergError::Unsupported {
                op: "update_namespace".to_owned(),
            },
            IcebergError::ExpiredCredentials,
            IcebergError::Catalog {
                kind: "Unexpected",
                retry_hint: crate::retry::RetryHint::Permanent,
                message: "boom".to_owned(),
                source: None,
            },
        ];
        for err in errors {
            let display = err.to_string();
            let debug = format!("{err:?}");
            for secret in [FIXTURE_TOKEN, FIXTURE_ACCESS_KEY, FIXTURE_SECRET_KEY] {
                assert!(
                    !display.contains(secret),
                    "Display leaked {secret}: {display}"
                );
                assert!(!debug.contains(secret), "Debug leaked {secret}: {debug}");
            }
        }
    }
}
