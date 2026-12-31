// SPDX-License-Identifier: Apache-2.0
//! Pgwire session. Behind `client`. One session per task; no pool, no reconnect.

use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use tokio::task::JoinHandle;
use tokio_postgres::config::SslMode as PgSslMode;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

use super::error::RwError;
use super::exec::{
    Row, RwExecutor, columns_of as columns_of_exec, object_exists as object_exists_exec,
};
use super::ids::{DbName, SchemaName};
use super::render::{Statement, render_create_database, render_create_schema};
use super::spec::RwObjectKind;
use crate::ids::{ObjectName, OrgId};
use crate::secret::Secret;
use crate::types::Column;

pub use crate::ssl::SslMode;

fn default_port() -> u16 {
    4566
}

/// Cluster identity. Holds no database name — that is a per-connect argument.
#[derive(Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RwConfig {
    /// Hostname or IP.
    pub host: String,
    /// Pgwire port. Default `4566`.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Database user.
    pub user: String,
    /// Database password. Redacted in [`Debug`].
    pub password: Secret<String>,
    /// TLS policy. Default [`SslMode::Disabled`].
    #[serde(default)]
    pub ssl_mode: SslMode,
    /// Root certificate path. Unused when [`SslMode::Disabled`].
    #[serde(default)]
    pub ssl_root_cert: Option<PathBuf>,
}

impl fmt::Debug for RwConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RwConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("ssl_mode", &self.ssl_mode)
            .field("ssl_root_cert", &self.ssl_root_cert)
            .finish_non_exhaustive()
    }
}

impl RwConfig {
    /// Field-wise constructor. `ssl_mode` is [`SslMode::Disabled`].
    pub fn new(
        host: impl Into<String>,
        port: u16,
        user: impl Into<String>,
        password: Secret<String>,
    ) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            password,
            ssl_mode: SslMode::Disabled,
            ssl_root_cert: None,
        }
    }

    /// Connect to the admin database `dev`.
    ///
    /// # Errors
    ///
    /// Returns [`RwError::Config`] when a required field is empty or TLS is
    /// requested, or a Retryable [`RwError::Driver`] when the socket fails.
    pub async fn connect_admin(&self) -> Result<RwAdmin, RwError> {
        let conn = self.connect_db(&DbName::new("dev")).await?;
        Ok(RwAdmin {
            config: self.clone(),
            conn,
        })
    }

    /// Connect to `db`.
    ///
    /// # Errors
    ///
    /// Returns [`RwError::Config`] when a required field is empty or TLS is
    /// requested, or a Retryable [`RwError::Driver`] when the socket fails.
    pub async fn connect(&self, db: &DbName) -> Result<RwSession, RwError> {
        let conn = self.connect_db(db).await?;
        Ok(RwSession { conn })
    }

    async fn connect_db(&self, db: &DbName) -> Result<Conn, RwError> {
        if self.host.trim().is_empty() {
            return Err(RwError::config("host"));
        }
        if self.user.trim().is_empty() {
            return Err(RwError::config("user"));
        }
        if self.ssl_mode != SslMode::Disabled {
            return Err(RwError::config("ssl_mode"));
        }

        let mut pg = tokio_postgres::Config::new();
        pg.host(&self.host)
            .port(self.port)
            .user(&self.user)
            .password(self.password.expose())
            .dbname(db.as_str())
            .application_name("stair-worker")
            .ssl_mode(PgSslMode::Disable);

        let (client, connection) = pg.connect(NoTls).await.map_err(RwError::from_driver)?;
        let handle = tokio::spawn(async move {
            if let Err(err) = connection.await {
                tracing::error!(error = %err, "risingwave connection closed");
            }
        });
        Ok(Conn {
            client: Some(client),
            handle: Some(handle),
        })
    }
}

struct Conn {
    client: Option<Client>,
    handle: Option<JoinHandle<()>>,
}

impl Conn {
    fn client(&mut self) -> Result<&Client, RwError> {
        self.client.as_ref().ok_or_else(RwError::closed)
    }

    async fn execute(&mut self, stmt: &Statement) -> Result<Vec<Row>, RwError> {
        tracing::debug!(statement = %stmt, "risingwave execute");
        let messages = self
            .client()?
            .simple_query(stmt.sql())
            .await
            .map_err(RwError::from_driver)?;
        Ok(rows_from_simple_query(messages))
    }

    async fn shutdown(&mut self) {
        self.client.take();
        if let Some(handle) = self.handle.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.client.take();
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

fn rows_from_simple_query(messages: Vec<SimpleQueryMessage>) -> Vec<Row> {
    let mut rows = Vec::new();
    for msg in messages {
        let SimpleQueryMessage::Row(row) = msg else {
            continue;
        };
        let n = row.len();
        let mut cells = Vec::with_capacity(n);
        for i in 0..n {
            cells.push(row.get(i).map(str::to_owned));
        }
        rows.push(Row(cells));
    }
    rows
}

/// Session on the admin database `dev`.
pub struct RwAdmin {
    config: RwConfig,
    conn: Conn,
}

impl RwAdmin {
    /// `CREATE DATABASE IF NOT EXISTS` for `org`.
    ///
    /// # Errors
    ///
    /// Returns [`RwError`] if the statement fails.
    pub async fn ensure_database(&mut self, org: &OrgId) -> Result<(), RwError> {
        let stmt = render_create_database(org);
        let _ = self.conn.execute(&stmt).await?;
        Ok(())
    }

    /// Open a session on the org database.
    ///
    /// # Errors
    ///
    /// Returns [`RwError`] if the new connection fails.
    pub async fn open(&self, org: &OrgId) -> Result<RwSession, RwError> {
        self.config.connect(&DbName::from(org)).await
    }

    /// Drop the client and abort the driver task.
    pub async fn close(mut self) {
        self.conn.shutdown().await;
    }
}

/// Session on an org database.
pub struct RwSession {
    conn: Conn,
}

impl RwSession {
    /// `CREATE SCHEMA IF NOT EXISTS`. `public` is a no-op.
    ///
    /// # Errors
    ///
    /// Returns [`RwError`] if the statement fails.
    pub async fn ensure_schema(&mut self, schema: SchemaName) -> Result<(), RwError> {
        if !schema.needs_create() {
            return Ok(());
        }
        let stmt = render_create_schema(schema);
        let _ = self.conn.execute(&stmt).await?;
        Ok(())
    }

    /// Catalog existence probe.
    ///
    /// # Errors
    ///
    /// Returns [`RwError`] if the probe statement fails.
    pub async fn object_exists(
        &mut self,
        kind: RwObjectKind,
        schema: SchemaName,
        name: &ObjectName,
    ) -> Result<bool, RwError> {
        object_exists_exec(self, kind, schema, name).await
    }

    /// Columns of `schema.name` in ordinal order.
    ///
    /// # Errors
    ///
    /// Returns [`RwError::UnknownColumnType`] or [`RwError::Decode`].
    pub async fn columns_of(
        &mut self,
        schema: SchemaName,
        name: &ObjectName,
    ) -> Result<Vec<Column>, RwError> {
        columns_of_exec(self, schema, name).await
    }

    /// Drop the client and abort the driver task.
    pub async fn close(mut self) {
        self.conn.shutdown().await;
    }
}

impl RwExecutor for RwSession {
    fn execute(
        &mut self,
        stmt: &Statement,
    ) -> impl std::future::Future<Output = Result<Vec<Row>, RwError>> + Send {
        self.conn.execute(stmt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_omits_password() {
        let cfg = RwConfig::new(
            "localhost",
            4566,
            "root",
            Secret::new("hunter2".to_string()),
        );
        let debug = format!("{cfg:?}");
        assert!(!debug.contains("hunter2"), "password leaked: {debug}");
        assert!(debug.contains("localhost"));
        assert!(
            debug.contains(".."),
            "expected non-exhaustive Debug: {debug}"
        );
    }

    #[tokio::test]
    async fn connect_rejects_empty_host() {
        let cfg = RwConfig::new("", 4566, "root", Secret::new(String::new()));
        let err = match cfg.connect_admin().await {
            Err(err) => err,
            Ok(_) => panic!("empty host"),
        };
        assert!(matches!(err, RwError::Config { .. }));
        assert_eq!(err.retry_hint(), crate::RetryHint::Permanent);
    }

    #[tokio::test]
    async fn connect_rejects_non_disabled_tls() {
        let mut cfg = RwConfig::new("localhost", 4566, "root", Secret::new(String::new()));
        cfg.ssl_mode = SslMode::Required;
        let err = match cfg.connect_admin().await {
            Err(err) => err,
            Ok(_) => panic!("tls"),
        };
        assert!(matches!(err, RwError::Config { field } if field == "ssl_mode"));
    }
}
