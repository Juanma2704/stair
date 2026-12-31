// SPDX-License-Identifier: Apache-2.0
//! The app database login of each project (P13.13 D1, D5, D6): an apply opens it (E1), an admin
//! changes its password (E2), a controller without the public address closes every one (E3), and
//! a project that goes retires its own (E4).
//!
//! Every change of a login runs in the server's maintenance database (PD4) under one advisory
//! lock for the project, so two changes wait for each other and none waits for an apply. No
//! password and no connection string is logged or put in an error.

use std::fmt;
use std::time::Duration;

use rand::RngCore;
use stair_bridge::app_login::{self, AppLogin, FrontAddress};
use stair_bridge::provision::LoginPassword;
use stair_bridge::{PgSession, Secret, SecretSource, WriteError, scram_verifier};
use stair_catalog::{DatabaseLoginRow, OrgId};
use tokio::time::{Instant, sleep};

use crate::config::{OrgDbAdmin, PasswordMode, PublicAddress};
use crate::credentials::{Credentials, random_hex};
use crate::names::storage::org_database;
use crate::provision::OrgFailure;
use crate::provision::app_objects::{self, LakePart};
use crate::provision::steps::open;
#[cfg(test)]
use crate::provision::stop_at;

/// 32 hex digits, which need no escape in a connection string.
const PASSWORD_BYTES: usize = 16;
const SALT_BYTES: usize = 16;
/// How long a change of the password waits for the old connections to be gone.
const END_WAIT: Duration = Duration::from_secs(5);
const END_PAUSE: Duration = Duration::from_millis(100);
/// `tuple concurrently updated`: another change of the same role came between.
const CONCURRENT_UPDATE: &str = "XX000";

/// Why a project has no connection string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NoLogin {
    NoAddress,
    NotEnforced,
    /// The public address is Supabase's shared pooler, which needs the project id in the user
    /// name, and stair's own server address does not hold it.
    NoProjectRef,
    /// A database of the server that every login may connect to.
    OpenDatabase(String),
    /// Such a database that the vendor owns, so that nobody can close it, and that stair uses:
    /// the maintenance database or the catalog's.
    VendorDatabase(String),
    NextDeploy,
    /// A step of an apply's [`DatabaseLogins::ensure`] failed; the next apply runs it again.
    Failed(String),
}

impl NoLogin {
    /// What an apply that could not open the login warns with.
    pub(crate) fn warning(&self) -> String {
        match self {
            Self::OpenDatabase(name) => format!(
                "the project has no database connection string: database `{name}` of the server \
                 takes connections from every login; its owner runs `REVOKE CONNECT ON DATABASE \
                 \"{name}\" FROM PUBLIC`, and the next deploy tries again"
            ),
            Self::VendorDatabase(name) => format!(
                "the project has no database connection string: database `{name}` of the server \
                 is the vendor's own, which takes connections from every login and which nobody \
                 can close, and stair uses it. If it is the maintenance database, set \
                 STAIR_ORG_PG_MAINTENANCE_DB to another one (on Neon: `neondb`); if the catalog \
                 is in a database of that name, move the catalog to a database of another name; \
                 do both when both hold. The next deploy tries again"
            ),
            Self::NoProjectRef => "the project has no database connection string: the public \
                 address is Supabase's shared pooler, so STAIR_ORG_PG_HOST must be the direct \
                 address db.<ref>.supabase.co, from which stair takes the project id"
                .to_owned(),
            why => format!(
                "the database connection string is not ready: {why}; the next deploy tries again"
            ),
        }
    }
}

/// The reason as the control protocol spells it.
impl fmt::Display for NoLogin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAddress => f.write_str("no_address"),
            Self::NotEnforced => f.write_str("not_enforced"),
            Self::NoProjectRef => f.write_str("no_project_ref"),
            Self::OpenDatabase(name) => write!(f, "open_database:{name}"),
            Self::VendorDatabase(name) => write!(f, "vendor_database:{name}"),
            Self::NextDeploy => f.write_str("next_deploy"),
            Self::Failed(reason) => f.write_str(reason),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum LoginError {
    /// The project has no connection string.
    #[error("database_login_unavailable: {0}")]
    Refused(NoLogin),
    /// The server or the catalog did not do a step. The text holds no secret.
    #[error("{0}")]
    Failed(String),
}

/// What the project's database holds for its login.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ProjectRead {
    pub lake: LakePart,
    pub waiting_rows: u64,
    pub refused_rows: u64,
}

#[derive(Debug)]
pub(crate) enum LoginState {
    /// `read` is `None` after a change of the password, which opens no session in the project's
    /// database.
    Ready {
        url: Secret<String>,
        read: Option<ProjectRead>,
    },
    None(NoLogin),
}

pub(crate) struct DatabaseLogins {
    pg: OrgDbAdmin,
    /// The public address of the Postgres server. `None`: no project has a string.
    address: Option<PublicAddress>,
    /// Where the database server reaches the Lake front.
    front: Option<FrontAddress>,
    /// Whether authorization is enforced.
    enforced: bool,
    /// The name of the catalog's database. `None`: the catalog is not in Postgres (PD11).
    catalog_database: Option<String>,
}

impl DatabaseLogins {
    pub(crate) fn new(
        pg: OrgDbAdmin,
        address: Option<PublicAddress>,
        front: Option<FrontAddress>,
        enforced: bool,
        catalog_database: Option<String>,
    ) -> Self {
        Self {
            pg,
            address,
            front,
            enforced,
            catalog_database,
        }
    }

    /// E1, at the end of each apply, under the org lock that the apply holds: the login that E6
    /// made may sign in with the stored password, which is made when there is none. It ends no
    /// connection. Nothing without the address or without enforced authorization.
    pub(crate) async fn ensure(&self, org: &OrgId) -> Result<(), NoLogin> {
        match self.usable_address() {
            Ok(_) => {}
            // The operator set an address that cannot work, which a deploy says.
            Err(NoLogin::NoProjectRef) => return Err(NoLogin::NoProjectRef),
            Err(_) => return Ok(()),
        }
        let opened = async {
            let mut admin = maintenance(&self.pg).await?;
            let opened = self.open_stored(&mut admin, org).await;
            admin.close().await;
            opened
        }
        .await;
        opened.map_err(|error| {
            let why = match error {
                LoginError::Refused(why) => why,
                LoginError::Failed(reason) => NoLogin::Failed(reason),
            };
            tracing::warn!(org = org.as_str(), reason = %why, "database login not open");
            why
        })
    }

    async fn open_stored(&self, admin: &mut PgSession, org: &OrgId) -> Result<(), LoginError> {
        let login = AppLogin::of(org);
        match observed(admin, &login).await?.as_str() {
            "open" => {}
            // D1, before a login may sign in.
            "closed" => self.no_open_database(admin, &login).await?,
            _ => return Err(LoginError::Failed("the login is not made".to_owned())),
        }
        #[cfg(test)]
        stop(&login, stop_at::Point::LoginChecked)?;
        lock(admin, &login).await?;
        let password = match self.stored(org).await? {
            Some(password) => password,
            None => {
                let password = Secret::new(random_hex(PASSWORD_BYTES));
                self.store(org, &password).await?;
                password
            }
        };
        #[cfg(test)]
        stop(&login, stop_at::Point::LoginStored)?;
        self.open_login(admin, &login, &password).await
    }

    /// E2: a new password, stored first; then the login is closed, its connections end, and it
    /// opens with the new one. It takes no org lock and opens no session in the project's
    /// database. A change that was cut leaves the login closed; this runs again over it.
    pub(crate) async fn change_password(
        &self,
        org: &OrgId,
        by: &str,
    ) -> Result<LoginState, LoginError> {
        tracing::info!(org = org.as_str(), by, "database password change asked");
        let address = match self.usable_address() {
            Ok(address) => Some(address),
            // No string can be shown, but the login may still sign in with a string that was
            // handed out: an admin must be able to shut it out (DL-5).
            Err(NoLogin::NoProjectRef) => None,
            Err(why) => return Err(LoginError::Refused(why)),
        };
        let login = AppLogin::of(org);
        let mut admin = maintenance(&self.pg).await?;
        let changed = self.replace(&mut admin, &login, org).await;
        // Ends the lock too.
        admin.close().await;
        let password = changed?;
        tracing::info!(org = org.as_str(), by, "database password changed");
        Ok(match address {
            Some((address, suffix)) => LoginState::Ready {
                url: connection_string(address, &login, suffix.as_deref(), &password),
                read: None,
            },
            None => LoginState::None(NoLogin::NoProjectRef),
        })
    }

    async fn replace(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
        org: &OrgId,
    ) -> Result<Secret<String>, LoginError> {
        lock(admin, login).await?;
        // A project has a string from its first stored password on. That the row opens is not
        // asked: a change replaces it.
        let row = self.creds()?.store.database_login(org).await;
        if row.map_err(catalog_failed)?.is_none() {
            return Err(LoginError::Refused(self.why_not(admin, login).await?));
        }
        match observed(admin, login).await?.as_str() {
            "open" => {}
            "closed" => self.no_open_database(admin, login).await?,
            _ => return Err(LoginError::Refused(NoLogin::NextDeploy)),
        }
        let password = Secret::new(random_hex(PASSWORD_BYTES));
        self.store(org, &password).await?;
        #[cfg(test)]
        stop(login, stop_at::Point::PasswordStored)?;
        close_login(admin, login).await?;
        #[cfg(test)]
        stop(login, stop_at::Point::LoginClosed)?;
        end_connections(admin, login).await?;
        #[cfg(test)]
        stop(login, stop_at::Point::ConnectionsEnded)?;
        self.open_login(admin, login, &password).await?;
        Ok(password)
    }

    /// Whether the project has a string, and the string, for an admin who asked as `by`.
    pub(crate) async fn state(&self, org: &OrgId, by: &str) -> Result<LoginState, LoginError> {
        tracing::info!(org = org.as_str(), by, "database connection string asked");
        let (address, suffix) = match self.usable_address() {
            Ok(usable) => usable,
            Err(why) => return Ok(LoginState::None(why)),
        };
        let login = AppLogin::of(org);
        let mut admin = maintenance(&self.pg).await?;
        let found = self.signs_in_with(&mut admin, &login, org).await;
        admin.close().await;
        let password = match found? {
            Ok(password) => password,
            Err(why) => return Ok(LoginState::None(why)),
        };
        let mut session = session(&self.pg, &org_database(org)).await?;
        let read = self.read_project(&mut session).await;
        session.close().await;
        Ok(LoginState::Ready {
            url: connection_string(address, &login, suffix.as_deref(), &password),
            read: Some(read?),
        })
    }

    /// The stored password of a login that is open, or why there is no string.
    async fn signs_in_with(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
        org: &OrgId,
    ) -> Result<Result<Secret<String>, NoLogin>, LoginError> {
        if observed(admin, login).await? == "open"
            && let Some(password) = self.stored(org).await?
        {
            return Ok(Ok(password));
        }
        Ok(Err(self.why_not(admin, login).await?))
    }

    /// The one place that turns a row of D1's check into a reason.
    async fn open_database(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
    ) -> Result<Option<NoLogin>, LoginError> {
        let catalog = self.catalog_database.as_deref();
        let rows = admin
            .query_statement_rows(&app_login::observe_open_databases(login, catalog))
            .await
            .map_err(|err| step_failed("pg_database", &err))?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(None);
        };
        let mut cells = row.into_iter();
        let (Some(Some(name)), Some(Some(vendors))) = (cells.next(), cells.next()) else {
            return Err(LoginError::Failed("pg_database: a short row".to_owned()));
        };
        Ok(Some(if vendors == "t" {
            NoLogin::VendorDatabase(name)
        } else {
            NoLogin::OpenDatabase(name)
        }))
    }

    /// D1: the login could connect to no other database of the server.
    async fn no_open_database(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
    ) -> Result<(), LoginError> {
        match self.open_database(admin, login).await? {
            Some(why) => Err(LoginError::Refused(why)),
            None => Ok(()),
        }
    }

    /// Why a login that does not sign in has no string.
    async fn why_not(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
    ) -> Result<NoLogin, LoginError> {
        let open = self.open_database(admin, login).await?;
        Ok(open.unwrap_or(NoLogin::NextDeploy))
    }

    async fn read_project(&self, session: &mut PgSession) -> Result<ProjectRead, LoginError> {
        let failed = |err| step_failed("saved rows", &err);
        let lake = app_objects::lake_part(session, self.front.as_ref())
            .await
            .map_err(|err| step_failed("stair_link", &err))?;
        let rows = session
            .query_statement_rows(&app_login::observe_saved_rows())
            .await
            .map_err(failed)?;
        let count = |index: usize| {
            rows.first()
                .and_then(|row| row.get(index)?.as_deref()?.parse().ok())
                .ok_or_else(|| LoginError::Failed("saved rows: no count".to_owned()))
        };
        Ok(ProjectRead {
            lake,
            waiting_rows: count(0)?,
            refused_rows: count(1)?,
        })
    }

    /// E4: before a project is dropped or destroyed, its login is closed, its connections end and
    /// its password is forgotten. The password goes here, under the lock, so that a change that
    /// waits for it cannot open the login again.
    pub(crate) async fn retire(&self, org: &OrgId) -> Result<(), LoginError> {
        let login = AppLogin::of(org);
        let mut admin = maintenance(&self.pg).await?;
        let retired = async {
            lock(&mut admin, &login).await?;
            if observed(&mut admin, &login).await? != "absent" {
                close_login(&mut admin, &login).await?;
                end_connections(&mut admin, &login).await?;
            }
            let store = &self.creds()?.store;
            store
                .delete_database_login(org)
                .await
                .map_err(catalog_failed)
        }
        .await;
        admin.close().await;
        retired
    }

    /// The address a string holds and what its user name ends in, or why no project has one.
    fn usable_address(&self) -> Result<(&PublicAddress, Option<String>), NoLogin> {
        let address = self.address.as_ref().ok_or(NoLogin::NoAddress)?;
        if !self.enforced {
            return Err(NoLogin::NotEnforced);
        }
        let suffix = pooler_suffix(&address.host, &self.pg.host)?;
        Ok((address, suffix))
    }

    fn creds(&self) -> Result<&Credentials, LoginError> {
        self.pg
            .credentials
            .as_ref()
            .ok_or_else(|| LoginError::Failed("credential store not attached".to_owned()))
    }

    async fn stored(&self, org: &OrgId) -> Result<Option<Secret<String>>, LoginError> {
        let creds = self.creds()?;
        let row = creds.store.database_login(org).await;
        let Some(row) = row.map_err(catalog_failed)? else {
            return Ok(None);
        };
        creds
            .sealer
            .open(
                &row.key_id,
                &database_login_context(org.as_str()),
                &row.sealed,
            )
            .map(Some)
            .map_err(|error| LoginError::Failed(format!("the stored password: {error}")))
    }

    async fn store(&self, org: &OrgId, password: &Secret<String>) -> Result<(), LoginError> {
        let creds = self.creds()?;
        let row = DatabaseLoginRow {
            org: org.clone(),
            sealed: creds
                .sealer
                .seal(&database_login_context(org.as_str()), password.expose()),
            key_id: creds.sealer.id().to_owned(),
        };
        creds
            .store
            .put_database_login(row)
            .await
            .map_err(catalog_failed)
    }

    /// Removes what the login set for itself, sets `password` and lets it sign in.
    async fn open_login(
        &self,
        admin: &mut PgSession,
        login: &AppLogin,
        password: &Secret<String>,
    ) -> Result<(), LoginError> {
        let verifier;
        let password = match self.pg.password_mode {
            PasswordMode::Verifier => {
                let mut salt = [0u8; SALT_BYTES];
                rand::rng().fill_bytes(&mut salt);
                verifier = scram_verifier(password.expose(), &salt);
                LoginPassword::Verifier(&verifier)
            }
            PasswordMode::Plaintext => LoginPassword::Plaintext(password),
        };
        let open = app_login::render_open_login(login, password)
            .map_err(|err| step_failed(login.role(), &err))?;
        change_role(admin, &open)
            .await
            .map_err(|err| step_failed(login.role(), &err))
    }
}

/// E3: closes every project's login on the server and ends its connections. A controller that
/// starts without the public address runs it once. The passwords stay.
pub(crate) async fn close_every_login(pg: &OrgDbAdmin) {
    let closed = async {
        let mut admin = maintenance(pg).await?;
        let roles = admin
            .query_statement_rows(&app_login::observe_login_roles())
            .await
            .map_err(|err| step_failed("pg_roles", &err));
        for row in roles.iter().flatten() {
            let Some(login) = row
                .first()
                .and_then(|role| AppLogin::of_role(role.as_deref()?))
            else {
                continue;
            };
            let closed = async {
                close_login(&mut admin, &login).await?;
                end_connections(&mut admin, &login).await
            }
            .await;
            if let Err(error) = closed {
                tracing::warn!(role = login.role(), %error, "database login not closed");
            }
        }
        admin.close().await;
        roles.map(drop)
    }
    .await;
    if let Err(error) = closed {
        tracing::warn!(%error, "database logins not closed");
    }
}

/// What the password of an org's app database login is sealed to.
pub(crate) fn database_login_context(org: &str) -> String {
    format!("database-login:{org}")
}

/// Supabase's shared pooler finds the project by the user name `<login>.<ref>`. `<ref>` is in
/// the project's direct address, `db.<ref>.supabase.co`. Any other public address takes the login's
/// name as it is. A host name is the same in any case, and with a final dot.
fn pooler_suffix(public_host: &str, org_host: &str) -> Result<Option<String>, NoLogin> {
    let host = |name: &str| name.trim_end_matches('.').to_ascii_lowercase();
    if !host(public_host).ends_with(".pooler.supabase.com") {
        return Ok(None);
    }
    host(org_host)
        .strip_prefix("db.")
        .and_then(|rest| rest.strip_suffix(".supabase.co"))
        .filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric()))
        .map(|id| Some(id.to_owned()))
        .ok_or(NoLogin::NoProjectRef)
}

/// The string of `login`. An address on the same machine needs no TLS (D1).
fn connection_string(
    address: &PublicAddress,
    login: &AppLogin,
    user_suffix: Option<&str>,
    password: &Secret<String>,
) -> Secret<String> {
    let user = match user_suffix {
        Some(suffix) => format!("{}.{suffix}", login.role()),
        None => login.role().to_owned(),
    };
    let tls = match address.host.as_str() {
        "localhost" | "127.0.0.1" | "::1" => "disable",
        _ => "verify-full",
    };
    let host = if address.host.contains(':') {
        format!("[{}]", address.host)
    } else {
        address.host.clone()
    };
    Secret::new(format!(
        "postgresql://{}:{}@{host}:{}/{}?sslmode={tls}",
        user,
        password.expose(),
        address.port,
        login.database()
    ))
}

/// Where a test cuts a change off.
#[cfg(test)]
fn stop(login: &AppLogin, point: stop_at::Point) -> Result<(), LoginError> {
    if stop_at::hit(login.database(), point) {
        return Err(LoginError::Failed("stopped".to_owned()));
    }
    Ok(())
}

async fn maintenance(pg: &OrgDbAdmin) -> Result<PgSession, LoginError> {
    session(pg, &pg.maintenance_database).await
}

/// A session of the owning role in `database`.
async fn session(pg: &OrgDbAdmin, database: &str) -> Result<PgSession, LoginError> {
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| LoginError::Failed("org database secret unreadable".to_owned()))?;
    open(pg, &password, database)
        .await
        .map_err(|failure| match failure {
            OrgFailure::Transient(err) => step_failed(database, &err),
            _ => LoginError::Failed(format!("`{database}` refused the session")),
        })
}

fn step_failed(object: &str, err: &WriteError) -> LoginError {
    LoginError::Failed(format!(
        "{object}: {} {}",
        err.redacted_message(),
        err.sqlstate()
    ))
}

fn catalog_failed(error: stair_catalog::CredentialError) -> LoginError {
    LoginError::Failed(format!("catalog: {error}"))
}

/// Held until the session closes.
async fn lock(admin: &mut PgSession, login: &AppLogin) -> Result<(), LoginError> {
    admin
        .execute_statement(&app_login::lock_login(login))
        .await
        .map(drop)
        .map_err(|err| step_failed(login.role(), &err))
}

/// `absent`, `closed` or `open`.
async fn observed(admin: &mut PgSession, login: &AppLogin) -> Result<String, LoginError> {
    let row = admin
        .query_row_text(&app_login::observe_login(login))
        .await
        .map_err(|err| step_failed(login.role(), &err))?;
    Ok(row.into_iter().next().flatten().unwrap_or_default())
}

/// A change of the login's role, in one transaction, run once more when another change of the
/// role came between.
async fn change_role(
    admin: &mut PgSession,
    statements: &[stair_bridge::table_sql::Statement],
) -> Result<(), WriteError> {
    match app_objects::run(admin, statements).await {
        Err(err) if err.sqlstate() == CONCURRENT_UPDATE => {
            app_objects::run(admin, statements).await
        }
        done => done,
    }
}

async fn close_login(admin: &mut PgSession, login: &AppLogin) -> Result<(), LoginError> {
    change_role(admin, &[app_login::render_close_login(login)])
        .await
        .map_err(|err| step_failed(login.role(), &err))
}

/// Ends each connection of the login and waits until none is listed, for [`END_WAIT`] at most.
/// What is left then is a process that is already ending: the login may not sign in.
async fn end_connections(admin: &mut PgSession, login: &AppLogin) -> Result<(), LoginError> {
    let until = Instant::now() + END_WAIT;
    loop {
        let rows = admin
            .query_statement_rows(&app_login::observe_login_connections(login))
            .await
            .map_err(|err| step_failed("pg_stat_activity", &err))?;
        if rows.is_empty() || Instant::now() >= until {
            return Ok(());
        }
        for pid in rows
            .iter()
            .filter_map(|row| row.first()?.as_deref()?.parse().ok())
        {
            if let Err(err) = admin
                .execute_statement(&app_login::render_end_connection(pid))
                .await
            {
                tracing::warn!(
                    role = login.role(),
                    sqlstate = err.sqlstate(),
                    error = err.redacted_message(),
                    "a connection of the database login was not ended"
                );
            }
        }
        sleep(END_PAUSE).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn string_of(host: &str) -> String {
        let address = PublicAddress {
            host: host.to_owned(),
            port: 5432,
        };
        let login = AppLogin::of(&OrgId::new("acme"));
        connection_string(&address, &login, None, &Secret::new("pw".to_owned()))
            .expose()
            .clone()
    }

    #[test]
    fn p1313_the_string_asks_for_verified_tls_off_the_own_machine() {
        let login = AppLogin::of(&OrgId::new("acme"));

        assert_eq!(
            string_of("db.example.com"),
            format!(
                "postgresql://{}:pw@db.example.com:5432/{}?sslmode=verify-full",
                login.role(),
                login.database()
            )
        );
        for host in ["localhost", "127.0.0.1"] {
            assert!(string_of(host).ends_with("?sslmode=disable"), "{host}");
        }
        assert!(string_of("::1").contains("@[::1]:5432/"));
        assert!(string_of("::1").ends_with("?sslmode=disable"));
        assert!(string_of("2001:db8::1").contains("@[2001:db8::1]:5432/"));
        assert!(string_of("2001:db8::1").ends_with("?sslmode=verify-full"));
    }

    #[test]
    fn p1313_the_project_id_comes_from_stairs_own_supabase_address() {
        let pooler = "aws-0-eu-west-1.pooler.supabase.com";
        assert_eq!(
            pooler_suffix(pooler, "db.abc123.supabase.co"),
            Ok(Some("abc123".to_owned()))
        );
        assert_eq!(
            pooler_suffix("AWS-0.Pooler.Supabase.com.", "DB.abc123.Supabase.co"),
            Ok(Some("abc123".to_owned()))
        );
        for own in [
            pooler,
            "db.example.com",
            "db..supabase.co",
            "db.a.b.supabase.co",
        ] {
            assert_eq!(
                pooler_suffix(pooler, own),
                Err(NoLogin::NoProjectRef),
                "{own}"
            );
        }
        for public in ["db.abc123.supabase.co", "db.example.com"] {
            assert_eq!(pooler_suffix(public, "db.abc123.supabase.co"), Ok(None));
        }
    }

    #[test]
    fn p1313_a_pooler_suffix_is_part_of_the_user_name_only() {
        let address = PublicAddress {
            host: "pooler.example.com".to_owned(),
            port: 5432,
        };
        let login = AppLogin::of(&OrgId::new("acme"));
        let password = Secret::new("pw".to_owned());

        let url = connection_string(&address, &login, Some("abc123"), &password);

        assert!(
            url.expose()
                .starts_with(&format!("postgresql://{}.abc123:pw@", login.role()))
        );
        assert!(url.expose().contains(&format!("/{}?", login.database())));
    }

    #[test]
    fn p1313_the_advice_for_a_vendors_database_has_no_revoke() {
        let vendors = NoLogin::VendorDatabase("postgres".to_owned());
        assert_eq!(vendors.to_string(), "vendor_database:postgres");
        let warning = vendors.warning();
        for said in ["STAIR_ORG_PG_MAINTENANCE_DB", "move the catalog"] {
            assert!(warning.contains(said), "{warning}");
        }
        assert!(!warning.contains("REVOKE"), "{warning}");

        let open = NoLogin::OpenDatabase("postgres".to_owned()).warning();
        assert!(
            open.contains("REVOKE CONNECT ON DATABASE \"postgres\" FROM PUBLIC"),
            "{open}"
        );
    }

    #[test]
    fn p1313_a_state_never_writes_its_string_out() {
        let ready = LoginState::Ready {
            url: Secret::new(string_of("localhost")),
            read: None,
        };

        assert!(!format!("{ready:?}").contains("postgresql"), "{ready:?}");
    }
}
