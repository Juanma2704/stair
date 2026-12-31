// SPDX-License-Identifier: Apache-2.0
//! [`PgConfig`] and [`PgSchema`].

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::is_plain_identifier;
use crate::retry::RetryHint;
use crate::secret::Secret;
use crate::ssl::SslMode;
use crate::write::WriteError;

use super::error::config;
use super::lead::SessionLead;
use super::session::PgSession;

fn default_port() -> u16 {
    5432
}

fn default_schema() -> PgSchema {
    PgSchema::public()
}

/// Validated Postgres schema name. Default is [`PgSchema::public`].
#[derive(Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct PgSchema(String);

impl PgSchema {
    /// Wrap `name` when it is a plain identifier.
    ///
    /// # Errors
    ///
    /// Returns a Permanent [`WriteError`] when `name` fails [`is_plain_identifier`].
    pub fn new(name: impl Into<String>) -> Result<Self, WriteError> {
        let name = name.into();
        if !is_plain_identifier(&name) {
            return Err(WriteError::classified(
                String::new(),
                RetryHint::Permanent,
                "config",
                None,
            ));
        }
        Ok(Self(name))
    }

    /// The `public` schema. Always present; never created.
    pub fn public() -> Self {
        Self("public".to_owned())
    }

    /// Catalog name as stored in Postgres.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether Stair issues `CREATE SCHEMA`. `public` always exists.
    pub fn needs_create(&self) -> bool {
        self.0 != "public"
    }
}

impl Default for PgSchema {
    fn default() -> Self {
        Self::public()
    }
}

impl fmt::Debug for PgSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("PgSchema").field(&self.0).finish()
    }
}

impl fmt::Display for PgSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for PgSchema {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for PgSchema {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let name = String::deserialize(deserializer)?;
        Self::new(name).map_err(serde::de::Error::custom)
    }
}

/// Serving-Postgres connection identity.
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct PgConfig {
    /// Hostname or IP.
    pub host: String,
    /// Postgres port. Default `5432`.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Database user.
    pub user: String,
    /// Database password. Redacted in [`Debug`].
    pub password: Secret<String>,
    /// Database name.
    pub database: String,
    /// Target schema. Default `public`.
    #[serde(default = "default_schema")]
    pub schema: PgSchema,
    /// TLS policy. Default [`SslMode::Disabled`].
    #[serde(default)]
    pub ssl_mode: SslMode,
    /// The controller's gate on this config's sessions (D14). `None` opens them ungated.
    #[serde(skip)]
    pub lead: Option<SessionLead>,
}

impl fmt::Debug for PgConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("database", &self.database)
            .field("schema", &self.schema)
            .field("ssl_mode", &self.ssl_mode)
            .finish_non_exhaustive()
    }
}

impl PgConfig {
    /// Field-wise constructor. Schema is `public`; TLS is [`SslMode::Disabled`].
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: Secret<String>,
        database: impl Into<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password,
            database: database.into(),
            schema: PgSchema::public(),
            ssl_mode: SslMode::Disabled,
            lead: None,
        }
    }

    /// Parses `postgres://user:password@host:port/database`. `sslmode=require`
    /// turns TLS on; any other `sslmode`, or none, connects without TLS.
    ///
    /// # Errors
    ///
    /// Returns a Permanent [`WriteError`] when the URL does not parse or lacks a
    /// single TCP host, a user or a database.
    pub fn from_url(url: &str) -> Result<Self, WriteError> {
        let parsed: tokio_postgres::Config = url.parse().map_err(|_| config())?;
        let [tokio_postgres::config::Host::Tcp(host)] = parsed.get_hosts() else {
            return Err(config());
        };
        let port = match parsed.get_ports() {
            [] => default_port(),
            [port] => *port,
            _ => return Err(config()),
        };
        let user = parsed.get_user().ok_or_else(config)?;
        let database = parsed.get_dbname().ok_or_else(config)?;
        let password = String::from_utf8(parsed.get_password().unwrap_or_default().to_vec())
            .map_err(|_| config())?;
        let mut cfg = Self::new(host.as_str(), port, user, Secret::new(password), database);
        if parsed.get_ssl_mode() == tokio_postgres::config::SslMode::Require {
            cfg.ssl_mode = SslMode::Required;
        }
        Ok(cfg)
    }

    /// Open a session. Issues `CREATE SCHEMA IF NOT EXISTS` when the schema is
    /// not `public`.
    ///
    /// # Errors
    ///
    /// Returns a Permanent [`WriteError`] when a required field is empty or TLS
    /// is requested, or a Retryable error when the socket fails.
    pub async fn connect(&self) -> Result<PgSession, WriteError> {
        PgSession::connect(self).await
    }

    /// Open a session on a schema the controller already created: no `CREATE SCHEMA`, so a role
    /// that holds only `CONNECT` on the database can use it.
    ///
    /// # Errors
    ///
    /// As [`Self::connect`].
    pub async fn connect_provisioned(&self) -> Result<PgSession, WriteError> {
        PgSession::connect_with(self, false).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_omits_password() {
        let cfg = PgConfig::new(
            "localhost",
            5432,
            "postgres",
            Secret::new("hunter2".to_string()),
            "serving",
        );
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("hunter2"), "password leaked: {debug}");
        assert!(debug.contains("localhost"));
        assert!(
            debug.contains(".."),
            "expected non-exhaustive Debug: {debug}"
        );
    }

    #[test]
    fn from_url_reads_every_part_and_decodes_the_password() {
        let cfg =
            PgConfig::from_url("postgres://app:p%40ss@db.example:6543/orders?sslmode=require")
                .expect("url");
        assert_eq!(cfg.host, "db.example");
        assert_eq!(cfg.port, 6543);
        assert_eq!(cfg.user, "app");
        assert_eq!(cfg.password.expose(), "p@ss");
        assert_eq!(cfg.database, "orders");
        assert_eq!(cfg.ssl_mode, SslMode::Required);

        let plain = PgConfig::from_url("postgres://app@localhost/orders").expect("url");
        assert_eq!(plain.port, 5432);
        assert_eq!(plain.ssl_mode, SslMode::Disabled);
    }

    #[test]
    fn from_url_refuses_a_url_without_user_or_database() {
        for url in [
            "postgres://localhost/orders",
            "postgres://app@localhost",
            "not a url",
        ] {
            let err = PgConfig::from_url(url).expect_err(url);
            assert_eq!(err.retry_hint(), RetryHint::Permanent, "{url}");
            assert_eq!(err.redacted_message(), "config", "{url}");
        }
    }

    #[test]
    fn public_schema_does_not_need_create() {
        assert!(!PgSchema::public().needs_create());
        assert_eq!(PgSchema::public().as_str(), "public");
        let other = PgSchema::new("serving").expect("plain ident");
        assert!(other.needs_create());
    }

    #[test]
    fn schema_rejects_non_plain_identifier() {
        let err = PgSchema::new("Serving").expect_err("uppercase");
        assert_eq!(err.retry_hint(), RetryHint::Permanent);
        assert!(err.sqlstate().is_empty());
        assert!(PgSchema::new("1bad").is_err());
        assert!(PgSchema::new("").is_err());
    }
}
