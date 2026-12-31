// SPDX-License-Identifier: Apache-2.0
//! `stair-controller rekey` (P12.44 D8, PD9, § 4.7): replaces every login-role row and query-token
//! row with new random values under the current key, then makes each org server hold the new
//! verifiers. It starts no server. It opens the catalog as the controller does, so it needs the
//! catalog ownership: against a Postgres catalog it fails while a controller runs.
//!
//! P13.13 E9: the user mapping of the Lake link takes the new query token, and the app database
//! login keeps its password, sealed again.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use stair_bridge::{PgSession, Secret, SecretSource, WriteError, app_login};
use stair_catalog::{
    BackendError, CredentialError, CredentialStore, DatabaseLoginRow, OrgId, RoleKind, RoleRow,
    SqlJobSpecStore,
};

use crate::config::{Config, OrgDbAdmin};
use crate::credentials::{Credentials, SealError, Sealer, query_token_context};
use crate::login::database_login_context;
use crate::names::storage::org_database;
use crate::provision::app_objects::LinkHeld;
use crate::provision::roles::{new_query_token_row, new_role_row, reconcile_roles};
use crate::provision::steps::open;

/// Why a re-key, or one org of it, did not finish. No variant carries a secret.
#[derive(Debug, thiserror::Error)]
pub enum RekeyError {
    /// `STAIR_ORG_PG_*` is unset: there is no org server to alter roles on.
    #[error("no org database is configured")]
    NoOrgServer,
    /// The owning role's password secret cannot be read.
    #[error("org database secret `{0}` unreadable")]
    OwnerSecret(String),
    /// `credential-key` is missing or malformed.
    #[error(transparent)]
    Key(#[from] SealError),
    /// The catalog did not open.
    #[error("catalog store unavailable")]
    Catalog(#[from] BackendError),
    /// The stored password of the app database login cannot be opened; its row is left as it is.
    #[error("database login password: {0}")]
    DatabaseLogin(#[source] SealError),
    /// A credential row could not be read or replaced.
    #[error("credential store failed")]
    Store(#[from] CredentialError),
    /// The org server refused a step; the text names the object, never a password.
    #[error("org server refused: {0}")]
    OrgServer(String),
    /// Orgs that did not finish; each repeats on the next `rekey` or its next apply.
    #[error("{failed} of {total} orgs failed")]
    Failed {
        /// Orgs that failed.
        failed: usize,
        /// Orgs the catalog holds role rows for.
        total: usize,
    },
}

/// Re-keys every org and prints one line per org.
///
/// # Errors
///
/// [`RekeyError`] when the setup fails, or [`RekeyError::Failed`] when any org did.
pub async fn rekey(config: Config) -> Result<(), RekeyError> {
    let admin = config.org_db.ok_or(RekeyError::NoOrgServer)?;
    let sealer = Arc::new(Sealer::from_secrets(&SecretSource::from_env())?);
    let store = Arc::new(SqlJobSpecStore::connect_with(config.catalog, config.authority).await?);
    let creds = Credentials::new(store as Arc<dyn CredentialStore>, sealer);

    let outcomes = rekey_with(&creds, &admin).await?;
    let total = outcomes.len();
    let mut failed = 0;
    for (org, outcome) in outcomes {
        match outcome {
            Ok(()) => println!("{}: rekeyed", org.as_str()),
            Err(error) => {
                failed += 1;
                println!("{}: failed: {error}", org.as_str());
            }
        }
    }
    if failed == 0 {
        Ok(())
    } else {
        Err(RekeyError::Failed { failed, total })
    }
}

/// [`rekey`] over open handles: each org's outcome, in org order, and no output.
///
/// # Errors
///
/// [`RekeyError`] when the owner password or the role rows cannot be read.
#[doc(hidden)]
pub async fn rekey_with(
    creds: &Credentials,
    admin: &OrgDbAdmin,
) -> Result<Vec<(OrgId, Result<(), RekeyError>)>, RekeyError> {
    let owner_password = SecretSource::from_env()
        .resolve(&admin.password)
        .map_err(|_| RekeyError::OwnerSecret(admin.password.as_str().to_owned()))?;
    rekey_orgs(creds, |org, kinds, query_token| {
        let owner_password = &owner_password;
        async move {
            let mut session = open(admin, owner_password, &org_database(&org))
                .await
                .map_err(org_server)?;
            let done = reconcile_roles(
                &mut session,
                creds,
                &org,
                &admin.user,
                &kinds,
                admin.password_mode,
            )
            .await
            .map_err(org_server);
            let done = match (done, query_token) {
                (Ok(()), Some(token)) => relink(&mut session, &admin.user, &token).await,
                (done, _) => done,
            };
            session.close().await;
            done
        }
    })
    .await
}

fn org_server(failure: impl std::fmt::Debug) -> RekeyError {
    RekeyError::OrgServer(format!("{failure:?}"))
}

/// Gives the user mapping of the Lake link `token`, where the database has a mapping. The
/// statement holds the token, so no failure repeats the statement.
async fn relink(
    session: &mut PgSession,
    owner: &str,
    token: &Secret<String>,
) -> Result<(), RekeyError> {
    let failed = |error: WriteError| {
        RekeyError::OrgServer(format!(
            "user mapping of the Lake link: {error} {}",
            error.sqlstate()
        ))
    };
    let held = LinkHeld::read(session, token).await.map_err(failed)?;
    if !held.user.is_empty() {
        let alter = app_login::render_alter_link_mapping(owner, token).map_err(failed)?;
        session.execute_statement(&alter).await.map_err(failed)?;
    }
    Ok(())
}

/// Seals the org's login password again under the current key. The password stays, because a
/// new one would cut off every app (P13.13 E9).
async fn reseal_login(creds: &Credentials, org: &OrgId) -> Result<(), RekeyError> {
    let Some(row) = creds.store.database_login(org).await? else {
        return Ok(());
    };
    let context = database_login_context(org.as_str());
    let password = creds
        .sealer
        .open(&row.key_id, &context, &row.sealed)
        .map_err(RekeyError::DatabaseLogin)?;
    let resealed = DatabaseLoginRow {
        sealed: creds.sealer.seal(&context, password.expose()),
        key_id: creds.sealer.id().to_owned(),
        org: row.org,
    };
    creds.store.put_database_login(resealed).await?;
    Ok(())
}

/// Per org, one at a time: replaces its role rows and its query-token row, calls `reconcile`
/// with the org, its role kinds and the new query token so the server takes the new verifiers
/// and token, then seals its login password again. A failed org keeps its replaced rows; the
/// next apply or `rekey` alters its roles from them (§ 4.7).
async fn rekey_orgs<F, Fut>(
    creds: &Credentials,
    mut reconcile: F,
) -> Result<Vec<(OrgId, Result<(), RekeyError>)>, RekeyError>
where
    F: FnMut(OrgId, Vec<RoleKind>, Option<Secret<String>>) -> Fut,
    Fut: Future<Output = Result<(), RekeyError>>,
{
    let mut by_org: BTreeMap<OrgId, Vec<RoleRow>> = BTreeMap::new();
    for row in creds.store.all_roles().await? {
        by_org.entry(row.org.clone()).or_default().push(row);
    }
    let mut outcomes = Vec::with_capacity(by_org.len());
    for (org, rows) in by_org {
        let kinds: Vec<RoleKind> = rows.iter().map(|row| row.kind).collect();
        let outcome = match replace_rows(creds, &org, &rows).await {
            Ok(query_token) => {
                let server = reconcile(org.clone(), kinds, query_token).await;
                server.and(reseal_login(creds, &org).await)
            }
            Err(error) => Err(error),
        };
        outcomes.push((org, outcome));
    }
    Ok(outcomes)
}

/// Returns the org's new query token, when it has a Table API role.
async fn replace_rows(
    creds: &Credentials,
    org: &OrgId,
    rows: &[RoleRow],
) -> Result<Option<Secret<String>>, RekeyError> {
    for row in rows {
        let replacement = new_role_row(creds, org, row.kind, &row.role);
        creds.store.replace_role(replacement).await?;
    }
    if !rows.iter().any(|row| row.kind == RoleKind::TableApi) {
        return Ok(None);
    }
    let row = new_query_token_row(creds, org);
    let token = creds
        .sealer
        .open(&row.key_id, &query_token_context(org.as_str()), &row.sealed)?;
    creds.store.replace_query_token(row).await?;
    Ok(Some(token))
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use stair_catalog::{CatalogStoreBackend, QueryTokenRow};

    use super::*;

    const KEY: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";

    async fn creds_with_rows() -> (Credentials, Arc<SqlJobSpecStore>) {
        let dir = std::env::temp_dir().join(format!("stair-rekey-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("credential-key"), KEY).expect("key file");
        let sealer = Sealer::from_secrets(&SecretSource::with_root(&dir)).expect("key");
        let _ = std::fs::remove_dir_all(&dir);
        let store = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let creds = Credentials::new(
            Arc::clone(&store) as Arc<dyn CredentialStore>,
            Arc::new(sealer),
        );
        let (acme, beta) = (OrgId::new("acme".to_owned()), OrgId::new("beta".to_owned()));
        for (org, kind, role) in [
            (&acme, RoleKind::Writer, "acme_writer"),
            (&acme, RoleKind::TableApi, "acme_table_api"),
            (&beta, RoleKind::Writer, "beta_writer"),
        ] {
            store
                .insert_role(new_role_row(&creds, org, kind, role))
                .await
                .expect("row");
        }
        store
            .insert_query_token(new_query_token_row(&creds, &acme))
            .await
            .expect("token");
        (creds, store)
    }

    /// What the server step saw for one org.
    #[derive(Debug)]
    struct Seen {
        kinds: Vec<RoleKind>,
        rows_already_replaced: bool,
        new_token_is_the_stored_one: bool,
    }

    async fn verifiers(store: &SqlJobSpecStore) -> BTreeMap<String, String> {
        let mut rows = store.all_roles().await.expect("rows");
        rows.drain(..).map(|row| (row.role, row.verifier)).collect()
    }

    async fn token_hashes(store: &SqlJobSpecStore) -> Vec<QueryTokenRow> {
        store.query_tokens().await.expect("tokens")
    }

    #[tokio::test]
    async fn rekey_replaces_rows_before_the_server_step_and_one_failed_org_leaves_the_rest_done() {
        let (creds, store) = creds_with_rows().await;
        let before = verifiers(&store).await;
        let tokens_before = token_hashes(&store).await;
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();

        let outcomes = rekey_orgs(&creds, |org, kinds, token| {
            let (store, before, seen) = (Arc::clone(&store), before.clone(), Arc::clone(&seen));
            let sealer = Arc::clone(&creds.sealer);
            async move {
                let stored = token_hashes(&store).await;
                let stored = stored.iter().find(|row| row.org == org).map(|row| {
                    sealer
                        .open(&row.key_id, &query_token_context(org.as_str()), &row.sealed)
                        .expect("opens")
                });
                let now = verifiers(&store).await;
                let replaced = now.iter().all(|(role, verifier)| {
                    !role.starts_with(org.as_str()) || before.get(role) != Some(verifier)
                });
                seen.lock().expect("lock").push(Seen {
                    kinds,
                    rows_already_replaced: replaced,
                    new_token_is_the_stored_one: token.as_ref().map(Secret::expose)
                        == stored.as_ref().map(Secret::expose),
                });
                if org.as_str() == "acme" {
                    Err(RekeyError::OrgServer("acme refused".to_owned()))
                } else {
                    Ok(())
                }
            }
        })
        .await
        .expect("listed");

        let seen = std::mem::take(&mut *seen.lock().expect("lock"));
        assert_eq!(
            seen.len(),
            2,
            "the failed org did not stop the next: {seen:?}"
        );
        assert!(seen.iter().all(|s| s.rows_already_replaced), "{seen:?}");
        assert!(
            seen.iter().all(|s| s.new_token_is_the_stored_one),
            "{seen:?}"
        );
        assert_eq!(seen[0].kinds.len(), 2);
        assert!(
            seen[0].kinds.contains(&RoleKind::Writer)
                && seen[0].kinds.contains(&RoleKind::TableApi)
        );
        assert!(outcomes[0].1.is_err() && outcomes[1].1.is_ok());
        let after = verifiers(&store).await;
        assert!(
            after
                .iter()
                .all(|(role, verifier)| before[role] != *verifier)
        );
        let tokens_after = token_hashes(&store).await;
        assert_eq!(tokens_after.len(), 1);
        assert_ne!(tokens_after[0].hash, tokens_before[0].hash);
        let key_id = creds.sealer.id();
        assert!(
            store
                .all_roles()
                .await
                .expect("rows")
                .iter()
                .all(|row| row.key_id == key_id)
        );
    }

    async fn login_password(creds: &Credentials, org: &str) -> (Vec<u8>, String) {
        let org = OrgId::new(org.to_owned());
        let row = creds.store.database_login(&org).await.expect("read");
        let row = row.expect("a login row");
        let context = database_login_context(org.as_str());
        let password = creds.sealer.open(&row.key_id, &context, &row.sealed);
        (row.sealed, password.expect("opens").expose().clone())
    }

    fn login_row(creds: &Credentials, org: &str, sealed_for: &str) -> DatabaseLoginRow {
        DatabaseLoginRow {
            org: OrgId::new(org.to_owned()),
            sealed: creds
                .sealer
                .seal(&database_login_context(sealed_for), "p1313Password"),
            key_id: creds.sealer.id().to_owned(),
        }
    }

    /// E9: the login password stays, sealed again, also when the server step fails. A row that
    /// does not open is left as it is and fails its org.
    #[tokio::test]
    async fn p1313_rekey_seals_the_login_password_again_and_keeps_it() {
        let (creds, store) = creds_with_rows().await;
        let acme = login_row(&creds, "acme", "acme");
        let unopenable = login_row(&creds, "beta", "another org");
        for row in [&acme, &unopenable] {
            store.put_database_login(row.clone()).await.expect("put");
        }

        let outcomes = rekey_orgs(&creds, |org, _, _| async move {
            if org.as_str() == "acme" {
                Err(RekeyError::OrgServer("acme refused".to_owned()))
            } else {
                Ok(())
            }
        })
        .await
        .expect("listed");

        let (sealed, password) = login_password(&creds, "acme").await;
        assert_ne!(sealed, acme.sealed);
        assert_eq!(password, "p1313Password");
        assert!(matches!(outcomes[0].1, Err(RekeyError::OrgServer(_))));
        assert!(matches!(outcomes[1].1, Err(RekeyError::DatabaseLogin(_))));
        let beta = OrgId::new("beta".to_owned());
        assert_eq!(
            store.database_login(&beta).await.expect("read"),
            Some(unopenable)
        );
    }

    #[tokio::test]
    async fn rekey_without_rows_does_nothing() {
        let (creds, store) = creds_with_rows().await;
        for role in ["acme_writer", "acme_table_api", "beta_writer"] {
            store.delete_role(role).await.expect("delete");
        }

        let outcomes = rekey_orgs(&creds, |_, _, _| async { Ok(()) })
            .await
            .expect("listed");

        assert!(outcomes.is_empty());
    }

    fn var(name: &str) -> String {
        std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
    }

    fn operator(creds: &Credentials) -> OrgDbAdmin {
        OrgDbAdmin {
            host: var("STAIR_ORG_PG_HOST"),
            port: var("STAIR_ORG_PG_PORT").parse().expect("port"),
            user: var("STAIR_ORG_PG_USER"),
            password: stair_bridge::SecretName::parse(&var("STAIR_ORG_PG_PASSWORD_SECRET"))
                .expect("secret name"),
            ssl_mode: stair_bridge::SslMode::Disabled,
            maintenance_database: "postgres".into(),
            password_mode: crate::config::PasswordMode::Verifier,
            deployment: crate::Deployment::Cloud,
            credentials: Some(creds.clone()),
            install: Arc::new(crate::NoInstallHook),
            lead: None,
        }
    }

    /// The setup superuser, in `database`.
    async fn superuser(database: &str) -> PgSession {
        let mut config =
            stair_bridge::PgConfig::from_url(&var("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
        config.database = database.to_owned();
        config.connect().await.expect("setup session")
    }

    /// `org`'s database as the owning role.
    async fn owned(admin: &OrgDbAdmin, org: &OrgId) -> PgSession {
        let password = SecretSource::from_env()
            .resolve(&admin.password)
            .expect("owner password");
        open(admin, &password, &org_database(org))
            .await
            .expect("owner session")
    }

    async fn link(admin: &OrgDbAdmin, org: &OrgId, token: &Secret<String>) -> Vec<Option<String>> {
        let mut session = owned(admin, org).await;
        let mut rows = session
            .query_statement_rows(&app_login::observe_link(token))
            .await
            .expect("observe");
        session.close().await;
        rows.remove(0)
    }

    async fn query_token(creds: &Credentials, org: &OrgId) -> Secret<String> {
        let rows = creds.store.query_tokens().await.expect("tokens");
        let row = rows
            .iter()
            .find(|row| &row.org == org)
            .expect("a token row");
        creds
            .sealer
            .open(&row.key_id, &query_token_context(org.as_str()), &row.sealed)
            .expect("opens")
    }

    /// V30: a project with a link and one without, and a mapping that a cut left on an older
    /// token.
    #[tokio::test]
    #[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
    async fn p1313_rekey_gives_the_link_the_new_token_and_keeps_the_login_password() {
        let (creds, store) = creds_with_rows().await;
        for role in ["acme_writer", "acme_table_api", "beta_writer"] {
            store.delete_role(role).await.expect("delete");
        }
        store
            .delete_org(&OrgId::new("acme".to_owned()))
            .await
            .expect("delete");
        let admin = operator(&creds);
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let linked = OrgId::new(format!("p1313-linked-{unique}"));
        let plain = OrgId::new(format!("p1313-plain-{unique}"));

        for org in [&linked, &plain] {
            let database = org_database(org);
            superuser("postgres")
                .await
                .execute(&format!(
                    "CREATE DATABASE \"{database}\" OWNER \"{}\"",
                    admin.user
                ))
                .await
                .expect("database");
            let roles = crate::names::storage::org_roles(org, &admin.user);
            for (kind, role) in [
                (RoleKind::Writer, roles.writer),
                (RoleKind::TableApi, roles.table_api),
            ] {
                let row = new_role_row(&creds, org, kind, &role);
                store.insert_role(row).await.expect("role row");
            }
            store
                .insert_query_token(new_query_token_row(&creds, org))
                .await
                .expect("token");
            store
                .put_database_login(login_row(&creds, org.as_str(), org.as_str()))
                .await
                .expect("login row");
        }

        let first = query_token(&creds, &linked).await;
        superuser(&org_database(&linked))
            .await
            .execute_statement(&app_login::render_link_extension())
            .await
            .expect("extension");
        superuser(&org_database(&linked))
            .await
            .execute(&format!(
                "GRANT USAGE ON FOREIGN DATA WRAPPER postgres_fdw TO \"{}\"",
                admin.user
            ))
            .await
            .expect("grant");
        let front = app_login::FrontAddress {
            host: "front.invalid".to_owned(),
            port: 5432,
        };
        let mut session = owned(&admin, &linked).await;
        for statement in [
            app_login::render_link_schema(),
            app_login::render_link_collation(),
            app_login::render_link_server(&front).expect("server"),
            app_login::render_link_mapping(&admin.user, &linked, &first).expect("mapping"),
        ] {
            session.execute_statement(&statement).await.expect("link");
        }
        session.close().await;

        for _ in 0..2 {
            let outcomes = rekey_with(&creds, &admin).await.expect("listed");
            assert!(
                outcomes.iter().all(|(_, outcome)| outcome.is_ok()),
                "{outcomes:?}"
            );
            let now = query_token(&creds, &linked).await;
            assert_ne!(now.expose(), first.expose());
            let cells = link(&admin, &linked, &now).await;
            assert_eq!(cells[4].as_deref(), Some(linked.as_str()));
            assert_eq!(cells[5].as_deref(), Some("t"), "the mapping has the token");
            let unmapped = link(&admin, &plain, &query_token(&creds, &plain).await).await;
            assert_eq!(unmapped[4].as_deref(), Some(""), "no mapping was made");
            for org in [&linked, &plain] {
                let (_, password) = login_password(&creds, org.as_str()).await;
                assert_eq!(password, "p1313Password");
            }
            // A `rekey` that was cut before the mapping: it still holds an older token.
            let mut session = owned(&admin, &linked).await;
            let stale = app_login::render_alter_link_mapping(&admin.user, &first);
            session
                .execute_statement(&stale.expect("alter"))
                .await
                .expect("stale mapping");
            session.close().await;
        }

        let roles: Vec<String> = store
            .all_roles()
            .await
            .expect("roles")
            .into_iter()
            .map(|row| row.role)
            .collect();
        for org in [&linked, &plain] {
            let database = org_database(org);
            superuser("postgres")
                .await
                .execute(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
                .await
                .expect("drop database");
        }
        for role in roles {
            superuser("postgres")
                .await
                .execute(&format!("DROP ROLE \"{role}\""))
                .await
                .expect("drop role");
        }
    }
}
