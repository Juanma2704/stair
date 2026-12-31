// SPDX-License-Identifier: Apache-2.0
//! The Batch task's org database: its two logins, its claim, and [`OrgDb`], the only way the
//! worker writes a run or a slot (P12.46 program section 7).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use stair_bridge::table_sql::Isolation;
use stair_bridge::{
    ClaimRequest, PgConfig, PgSchema, PgSession, PgStore, ProgressStore, Secret, SecretError,
    SecretName, SecretRef, SecretSource, SslMode, WriteError, schedule,
};
use stair_control::CredentialClient;
use stair_org::OrgLogin;
use stair_rt::CancellationToken;
use stair_table::OrgDbSecrets;

use crate::sink::OrgRole;
use crate::sink::lake::OrgDbEndpoint;
use crate::sink::serving::claim_to_task;
use crate::sink::{resolve_org_role, secret_name};
use crate::task::TaskError;

/// The pause after a Postgres error, before a loop tries again (section 7).
pub(crate) const RETRY_PAUSE: Duration = Duration::from_secs(5);

/// One org database login of the task. Its password is asked for at each connect.
#[derive(Clone)]
pub(crate) struct Login {
    role: Arc<OrgRole>,
    endpoint: OrgDbEndpoint,
    credentials: CredentialClient,
    secrets: SecretSource,
}

impl Login {
    /// The login `named` by the controller, on `database`.
    ///
    /// # Errors
    ///
    /// [`SecretError`] when the secret name is not one.
    pub(crate) fn new(
        named: &OrgLogin,
        database: &str,
        schema: PgSchema,
        endpoint: OrgDbEndpoint,
        credentials: CredentialClient,
        secrets: SecretSource,
    ) -> Result<Self, SecretError> {
        let role = OrgRole {
            user: named.user.clone(),
            password: SecretRef::Named(SecretName::parse(&named.secret)?),
            database: database.to_owned(),
            schema,
        };
        Ok(Self {
            role: Arc::new(role),
            endpoint,
            credentials,
            secrets,
        })
    }

    /// The login as the execution log registers it.
    pub(crate) fn role(&self) -> OrgRole {
        OrgRole {
            user: self.role.user.clone(),
            password: self.role.password.clone(),
            database: self.role.database.clone(),
            schema: self.role.schema.clone(),
        }
    }

    async fn pg_config(&self) -> Result<PgConfig, TaskError> {
        let endpoint = &self.endpoint;
        self.role
            .pg_config(
                &endpoint.host,
                endpoint.port,
                endpoint.ssl_mode,
                &self.credentials,
                &self.secrets,
            )
            .await
    }

    async fn connect(&self) -> Result<PgSession, WriteError> {
        let config = self.pg_config().await.map_err(|error| {
            tracing::warn!(error = %error, "org database login");
            WriteError::transient("org_login")
        })?;
        config.connect_provisioned().await.inspect_err(|error| {
            if error.is_login_refusal() {
                self.credentials.refused(secret_name(&self.role.password));
            }
        })
    }
}

/// `stair-table` asks for the URL of the Table API login by its secret name. The task serves
/// one org, so any other name is refused.
#[async_trait]
impl OrgDbSecrets for Login {
    async fn url(&self, secret: &stair_table::SecretRef) -> Result<Secret<String>, SecretError> {
        let name = SecretName::parse(secret.as_str())?;
        let not_found = || SecretError::NotFound { name: name.clone() };
        if name.as_str() != secret_name(&self.role.password) {
            return Err(not_found());
        }
        let sslmode = match self.endpoint.ssl_mode {
            SslMode::Disabled => "disable",
            SslMode::Required => "require",
            _ => return Err(not_found()),
        };
        let password = resolve_org_role(&self.role.password, &self.credentials, &self.secrets)
            .await
            .map_err(|_| {
                tracing::warn!(secret = name.as_str(), "no password for the Table API role");
                not_found()
            })?;
        // Every byte but a letter or a digit is encoded, so a password never changes which
        // host the URL names.
        let password: String = password
            .expose()
            .bytes()
            .map(|byte| match byte {
                byte if byte.is_ascii_alphanumeric() => char::from(byte).to_string(),
                byte => format!("%{byte:02X}"),
            })
            .collect();
        let OrgDbEndpoint { host, port, .. } = &self.endpoint;
        let (user, database) = (&self.role.user, &self.role.database);
        Ok(Secret::new(format!(
            "postgres://{user}:{password}@{host}:{port}/{database}?sslmode={sslmode}"
        )))
    }

    fn refused(&self, _secret: &stair_table::SecretRef) {
        self.credentials.refused(secret_name(&self.role.password));
    }
}

/// The task's claim (P12.42 D-BI11): one `writer_progress` row, `{user}.batch`. A newer task of
/// the org raises its incarnation.
pub(crate) struct TaskClaim {
    writer: String,
    incarnation: i64,
}

impl TaskClaim {
    pub(crate) async fn take(login: &Login) -> Result<Self, TaskError> {
        let config = login.pg_config().await?;
        let writer = format!("{}.batch", config.user);
        let request = ClaimRequest {
            writer: writer.clone(),
            stream: "batch".to_owned(),
            partitions: vec![(0, None)],
        };
        let state = PgStore::provisioned(config)
            .claim(&request)
            .await
            .map_err(|error| claim_to_task(&writer, error))?;
        let incarnation = state
            .parts
            .iter()
            .find(|part| part.partition == 0)
            .map(|part| part.incarnation)
            .ok_or_else(|| TaskError::new("the claim returned no row"))?;
        Ok(Self {
            writer,
            incarnation,
        })
    }
}

/// What a transaction checks before its work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hold {
    /// Nothing: the row lock is enough.
    Nothing,
    /// This task still holds the claim.
    Task,
    /// It holds the claim, and its document is the current one (SA-L10).
    TaskAndDocument,
}

/// Why a transaction changed nothing.
#[derive(Debug)]
pub(crate) enum DbStop {
    /// The document is newer than this task's.
    DocumentMoved,
    /// A newer task holds the claim.
    Replaced,
    Postgres(WriteError),
}

impl From<WriteError> for DbStop {
    fn from(error: WriteError) -> Self {
        Self::Postgres(error)
    }
}

impl DbStop {
    /// The part of the section 7 table that every loop shares. A moved document waits to be
    /// stopped and returns `None`: ending would only make the controller start the task again.
    /// A replaced task ends with an error. A Postgres error comes back for the loop to retry.
    pub(crate) async fn settle(
        self,
        stop: &CancellationToken,
    ) -> Result<Option<WriteError>, TaskError> {
        match self {
            Self::DocumentMoved => {
                stop.cancelled().await;
                Ok(None)
            }
            Self::Replaced => Err(TaskError::new("a newer Batch task holds the claim")),
            Self::Postgres(error) => Ok(Some(error)),
        }
    }
}

/// One loop's session to the org database, opened on first use.
pub(crate) struct OrgDb {
    writer: Login,
    claim: Arc<TaskClaim>,
    document: Arc<str>,
    session: Option<PgSession>,
}

impl OrgDb {
    pub(crate) fn new(writer: Login, claim: Arc<TaskClaim>, document: Arc<str>) -> Self {
        Self {
            writer,
            claim,
            document,
            session: None,
        }
    }

    /// Begins, checks what `hold` names, runs `work` and commits.
    pub(crate) async fn transaction<T>(
        &mut self,
        hold: Hold,
        work: impl AsyncFnOnce(&mut PgSession) -> Result<T, WriteError>,
    ) -> Result<T, DbStop> {
        let mut db = self.take_session().await?;
        db.begin().await?;
        self.check_hold(&mut db, hold).await?;
        let done = work(&mut db).await?;
        db.commit().await?;
        self.session = Some(db);
        Ok(done)
    }

    /// [`OrgDb::transaction`] for work that reads for long before it may lock: `stage` runs
    /// first, with the claim and the document free, then the checks of `hold`, then `work`
    /// (P12.48 ST6). At `READ COMMITTED` and with no statement limit, and Postgres ends the
    /// transaction within a second of a lost client.
    pub(crate) async fn staged<S, T, E: From<DbStop>>(
        &mut self,
        stage: impl AsyncFnOnce(&mut PgSession) -> Result<S, E>,
        hold: Hold,
        work: impl AsyncFnOnce(&mut PgSession, S) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut db = self.take_session().await?;
        let begun = async {
            db.begin_with(Isolation::ReadCommitted, 0).await?;
            db.execute("SET LOCAL client_connection_check_interval = '1s'")
                .await
        };
        begun.await.map_err(DbStop::from)?;
        let staged = stage(&mut db).await?;
        self.check_hold(&mut db, hold).await?;
        let done = work(&mut db, staged).await?;
        db.commit().await.map_err(DbStop::from)?;
        self.session = Some(db);
        Ok(done)
    }

    /// The session, out of the field while in use: an error or a dropped call closes it, which
    /// rolls its transaction back.
    async fn take_session(&mut self) -> Result<PgSession, DbStop> {
        Ok(match self.session.take() {
            Some(db) => db,
            None => self.writer.connect().await?,
        })
    }

    async fn check_hold(&self, db: &mut PgSession, hold: Hold) -> Result<(), DbStop> {
        if hold != Hold::Nothing
            && !schedule::hold_task(db, &self.claim.writer, self.claim.incarnation).await?
        {
            return Err(DbStop::Replaced);
        }
        if hold == Hold::TaskAndDocument && !schedule::hold_document(db, &self.document).await? {
            return Err(DbStop::DocumentMoved);
        }
        Ok(())
    }
}
