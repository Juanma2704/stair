// SPDX-License-Identifier: Apache-2.0
//! The one reconciler of org login roles (P12.44 D3, § 4.3). The catalog row is the spec: the
//! reconciler stores a random sealed password and its SCRAM verifier once, then sets the verifier
//! on every apply, or the opened password when the mode is `plaintext` (A2-D5). No other code in the controller writes a login-role statement.

use std::future::Future;

use rand::RngCore;
use sha2::{Digest, Sha256};
use stair_bridge::provision::{
    LoginPassword, observe_schema, render_egress_alter, render_egress_role, render_login_role,
    render_relay_alter, render_relay_role, render_table_api_grants, render_writer_grants,
};
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{PgSession, Secret, WriteError, is_plain_identifier, scram_verifier};
use stair_catalog::{CredentialError, OrgId, QueryTokenRow, RoleKind, RoleRow};

use super::OrgFailure;
use super::steps::{cell, fail, permanent};
use crate::config::PasswordMode;
use crate::credentials::{Credentials, query_token_context, random_hex, role_context};
use crate::names::storage::{egress_role, org_database, org_roles, relay_role, writer_schema};

/// Random bytes behind a role password and a query token (64 hex digits).
const SECRET_BYTES: usize = 32;
const SALT_BYTES: usize = 16;

/// The owning role's membership in a login role, judged over all its rows, one per grantor
/// (design OM1): `absent` (no such role), `foreign` (the owner is no superuser and holds `ADMIN`
/// on no row), `inherits` (`INHERIT` on some row), `no_set` (`SET` on no row) or `ok`. Binds:
/// role name, owning role. RDS denies `pg_authid`, so this reads `pg_roles`.
const OBSERVE_MEMBERSHIP: &str = "\
SELECT CASE \
  WHEN r.oid IS NULL THEN 'absent' \
  WHEN NOT (o.rolsuper OR coalesce(bool_or(m.admin_option), false)) THEN 'foreign' \
  WHEN coalesce(bool_or(m.inherit_option), false) THEN 'inherits' \
  WHEN NOT coalesce(bool_or(m.set_option), false) THEN 'no_set' \
  ELSE 'ok' END \
FROM pg_catalog.pg_roles o \
LEFT JOIN pg_catalog.pg_roles r ON r.rolname = $1::text \
LEFT JOIN pg_catalog.pg_auth_members m ON m.roleid = r.oid AND m.member = o.oid \
WHERE o.rolname = $2::text \
GROUP BY r.oid, o.rolsuper";

const ROLE_NOT_OURS: &str = "login role not administered by the owning role";
const ROLE_INHERITED: &str = "login role inherited by the owning role";
const ROLE_OF_ANOTHER_ORG: &str = "login role belongs to another org";
const ROW_UNOPENABLE: &str = "credential row cannot be opened with the credential key";
const STORE_UNAVAILABLE: &str = "credential store unavailable";

fn store_error(error: &CredentialError, object: &str) -> OrgFailure {
    match error {
        CredentialError::OrgMismatch => permanent(object, ROLE_OF_ANOTHER_ORG),
        _ => {
            tracing::warn!(object, %error, "credential store failed");
            OrgFailure::Transient(WriteError::transient(STORE_UNAVAILABLE))
        }
    }
}

fn role_name(org: &OrgId, owner: &str, kind: RoleKind) -> String {
    match kind {
        RoleKind::Writer => org_roles(org, owner).writer,
        RoleKind::TableApi => org_roles(org, owner).table_api,
        RoleKind::Egress => egress_role(org),
        RoleKind::Relay => relay_role(org),
    }
}

fn sha256(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

/// A row for `role` with a new random password, sealed and hashed under the current key. Stored
/// by [`ensure_row`] and by `rekey`.
pub(crate) fn new_role_row(
    creds: &Credentials,
    org: &OrgId,
    kind: RoleKind,
    role: &str,
) -> RoleRow {
    let password = random_hex(SECRET_BYTES);
    let mut salt = [0u8; SALT_BYTES];
    rand::rng().fill_bytes(&mut salt);
    RoleRow {
        role: role.to_owned(),
        org: org.clone(),
        kind,
        sealed: creds.sealer.seal(&role_context(role), &password),
        verifier: scram_verifier(&password, &salt),
        key_id: creds.sealer.id().to_owned(),
    }
}

/// The org's query token, new and random: sealed for the Table API, hashed for the workers (D10).
pub(crate) fn new_query_token_row(creds: &Credentials, org: &OrgId) -> QueryTokenRow {
    let token = random_hex(SECRET_BYTES);
    QueryTokenRow {
        org: org.clone(),
        sealed: creds
            .sealer
            .seal(&query_token_context(org.as_str()), &token),
        key_id: creds.sealer.id().to_owned(),
        hash: sha256(&token),
    }
}

/// The row that holds `role`: the stored one, or a new one with a random password.
async fn ensure_row(
    creds: &Credentials,
    org: &OrgId,
    kind: RoleKind,
    role: &str,
) -> Result<RoleRow, OrgFailure> {
    if let Some(row) = creds
        .store
        .role(role)
        .await
        .map_err(|error| store_error(&error, role))?
    {
        return Ok(row);
    }
    let row = new_role_row(creds, org, kind, role);
    creds
        .store
        .insert_role(row)
        .await
        .map_err(|error| store_error(&error, role))
}

/// The row of `role` and its opened password, once the row is the org's and the credential key
/// opens it. A failure never replaces the row: one misconfigured controller must not rotate every
/// login (D8).
async fn confirmed_row(
    creds: &Credentials,
    org: &OrgId,
    kind: RoleKind,
    role: &str,
) -> Result<(RoleRow, Secret<String>), OrgFailure> {
    let row = ensure_row(creds, org, kind, role).await?;
    if row.org != *org {
        return Err(permanent(role, ROLE_OF_ANOTHER_ORG));
    }
    let password = creds
        .sealer
        .open(&row.key_id, &role_context(role), &row.sealed)
        .map_err(|_| permanent(role, ROW_UNOPENABLE))?;
    Ok((row, password))
}

/// The org's one query token, stored once (D10).
async fn ensure_query_token(creds: &Credentials, org: &OrgId) -> Result<(), OrgFailure> {
    creds
        .store
        .insert_query_token(new_query_token_row(creds, org))
        .await
        .map(drop)
        .map_err(|error| store_error(&error, org.as_str()))
}

/// The statements that make `role` match its row. `exists` picks `ALTER` over `CREATE`.
fn render_login(
    kind: RoleKind,
    database: &str,
    role: &str,
    password: LoginPassword<'_>,
    exists: bool,
) -> Result<Vec<Statement>, WriteError> {
    match (kind, exists) {
        (RoleKind::Egress, false) => render_egress_role(database, role, password),
        (RoleKind::Egress, true) => render_egress_alter(role, password).map(|alter| vec![alter]),
        (RoleKind::Relay, false) => render_relay_role(database, role, password),
        (RoleKind::Relay, true) => render_relay_alter(role, password),
        (RoleKind::Writer | RoleKind::TableApi, _) => {
            Ok(vec![render_login_role(role, password, exists)?])
        }
    }
}

/// The password `mode` sets: the row's verifier, or its opened password.
fn login_password<'a>(
    mode: PasswordMode,
    row: &'a RoleRow,
    opened: &'a Secret<String>,
) -> LoginPassword<'a> {
    match mode {
        PasswordMode::Verifier => LoginPassword::Verifier(&row.verifier),
        PasswordMode::Plaintext => LoginPassword::Plaintext(opened),
    }
}

/// The owning role's grant of `role`, never inherited. Without `admin` it is the writer's
/// `SET`-only grant: the owner sets the writer's role for `ADD COLUMN` (D-RW28, design OM2).
/// With `admin` it is the one `ADMIN` grant on a role created in this transaction that Postgres
/// gave the owner no `ADMIN` on (OM3); only the writer gets `SET`.
fn render_membership(
    kind: RoleKind,
    role: &str,
    owner: &str,
    admin: bool,
) -> Result<Statement, WriteError> {
    if !is_plain_identifier(owner) {
        return Err(WriteError::refused("identifier: owning role"));
    }
    if !is_plain_identifier(role) {
        return Err(WriteError::refused("identifier: login role"));
    }
    let admin = if admin { "ADMIN OPTION, " } else { "" };
    let set = if kind == RoleKind::Writer {
        "TRUE"
    } else {
        "FALSE"
    };
    Ok(Statement::rendered(
        format!("GRANT \"{role}\" TO \"{owner}\" WITH {admin}INHERIT FALSE, SET {set}"),
        Vec::new(),
    ))
}

/// [`OBSERVE_MEMBERSHIP`] of `role`.
async fn membership(
    session: &mut PgSession,
    role: &str,
    owner: &str,
) -> Result<String, OrgFailure> {
    let observe = Statement::rendered(
        OBSERVE_MEMBERSHIP.to_owned(),
        vec![
            Param::Text(Some(role.to_owned())),
            Param::Text(Some(owner.to_owned())),
        ],
    );
    cell(session, &observe)
        .await
        .map_err(|error| fail(role, error))
}

async fn execute(
    session: &mut PgSession,
    role: &str,
    statements: &[Statement],
) -> Result<(), OrgFailure> {
    for statement in statements {
        session
            .execute_statement(statement)
            .await
            .map_err(|error| fail(role, error))?;
    }
    Ok(())
}

/// The org grants a writer or Table API role created now would otherwise never get: they are
/// made with the writer schema, once. None while the schema is absent, when that step is still
/// to run. Egress and relay roles carry their own grants in [`render_login`].
async fn render_missed_grants(
    session: &mut PgSession,
    kind: RoleKind,
    database: &str,
    role: &str,
) -> Result<Vec<Statement>, OrgFailure> {
    let render = match kind {
        RoleKind::Writer => render_writer_grants,
        RoleKind::TableApi => render_table_api_grants,
        RoleKind::Egress | RoleKind::Relay => return Ok(Vec::new()),
    };
    let schema = writer_schema();
    let observed = cell(session, &observe_schema(schema.as_str()))
        .await
        .map_err(|error| fail(role, error))?;
    if observed == "absent" {
        return Ok(Vec::new());
    }
    render(database, &schema, role).map_err(|error| fail(role, error))
}

/// Makes `role` match its row inside the caller's transaction (design OM4). A role the owner
/// cannot administer or inherits stops `Permanent` before any statement. The writer gets its
/// `SET` grant when it is new or has lost `SET` (OM2). A role created here whose owner Postgres
/// gave no `ADMIN` gets it once (OM3); a role that existed before never does (D3).
async fn reconcile_role(
    session: &mut PgSession,
    kind: RoleKind,
    database: &str,
    role: &str,
    owner: &str,
    password: LoginPassword<'_>,
) -> Result<(), OrgFailure> {
    let state = membership(session, role, owner).await?;
    match state.as_str() {
        "absent" | "no_set" | "ok" => {}
        "inherits" => return Err(permanent(role, ROLE_INHERITED)),
        _ => return Err(permanent(role, ROLE_NOT_OURS)),
    }
    let created = state == "absent";
    let mut statements = render_login(kind, database, role, password, !created)
        .map_err(|error| fail(role, error))?;
    if kind == RoleKind::Writer && (created || state == "no_set") {
        statements
            .push(render_membership(kind, role, owner, false).map_err(|error| fail(role, error))?);
    }
    if created {
        statements.extend(render_missed_grants(session, kind, database, role).await?);
    }
    execute(session, role, &statements).await?;
    if created {
        let mut after = membership(session, role, owner).await?;
        if after == "foreign" {
            let admin =
                render_membership(kind, role, owner, true).map_err(|error| fail(role, error))?;
            execute(session, role, &[admin]).await?;
            after = membership(session, role, owner).await?;
        }
        if !(after == "ok" || (kind != RoleKind::Writer && after == "no_set")) {
            return Err(permanent(role, ROLE_NOT_OURS));
        }
    }
    Ok(())
}

/// Makes every `kinds` login role of `org` match its catalog row, creating the row first (D3).
/// A row is stored before its role is set. Each role is set in a transaction of its own, so a
/// refusal leaves it as it was. A role the owning role cannot administer or inherits, a row of
/// another org, and a row the credential key cannot open stop the apply `Permanent` by role name.
pub(crate) async fn reconcile_roles(
    session: &mut PgSession,
    creds: &Credentials,
    org: &OrgId,
    owner: &str,
    kinds: &[RoleKind],
    mode: PasswordMode,
) -> Result<(), OrgFailure> {
    let database = org_database(org);
    if kinds.contains(&RoleKind::TableApi) {
        ensure_query_token(creds, org).await?;
    }
    for &kind in kinds {
        let role = role_name(org, owner, kind);
        let (row, opened) = confirmed_row(creds, org, kind, &role).await?;
        let password = login_password(mode, &row, &opened);
        session.begin().await.map_err(|error| fail(&role, error))?;
        let done = reconcile_role(session, kind, &database, &role, owner, password).await;
        if done.is_err() {
            let _ = session.rollback().await;
            return done;
        }
        session.commit().await.map_err(|error| fail(&role, error))?;
    }
    Ok(())
}

/// Runs `drop`, then deletes `role`'s row. A failed drop keeps the row (PD2).
pub(super) async fn drop_role_then_row(
    creds: &Credentials,
    role: &str,
    drop: impl Future<Output = Result<(), OrgFailure>>,
) -> Result<(), OrgFailure> {
    drop.await?;
    creds
        .store
        .delete_role(role)
        .await
        .map_err(|error| store_error(&error, role))
}

/// Runs `drop`, then deletes every catalog row of `org`. A failed drop keeps them (PD2).
pub(super) async fn drop_org_then_rows(
    creds: &Credentials,
    org: &OrgId,
    drop: impl Future<Output = Result<(), OrgFailure>>,
) -> Result<(), OrgFailure> {
    drop.await?;
    creds
        .store
        .delete_org(org)
        .await
        .map_err(|error| store_error(&error, org.as_str()))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use stair_bridge::SecretSource;
    use stair_catalog::{CatalogStoreBackend, CredentialStore, SqlJobSpecStore};

    use super::*;
    use crate::credentials::Sealer;

    const KEY_A: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";
    const KEY_B: &str = "QkxVRSBTVUJNQVJJTkUgQkxVRSBTVUJNQVJJTkUgQkw=";

    /// A sealer read from its own key file. Every call gets its own folder: two tests on one key
    /// would otherwise remove the folder the other is still reading.
    fn sealer(key: &str) -> Sealer {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let call = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("stair-roles-{}-{call}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("credential-key"), key).expect("key file");
        let sealer = Sealer::from_secrets(&SecretSource::with_root(&dir)).expect("key");
        let _ = std::fs::remove_dir_all(&dir);
        sealer
    }

    async fn creds(key: &str) -> (Credentials, Arc<SqlJobSpecStore>) {
        let store = Arc::new(
            SqlJobSpecStore::connect(CatalogStoreBackend::Mem)
                .await
                .expect("an in-memory catalog always connects"),
        );
        let sealer = Arc::new(sealer(key));
        let creds = Credentials::new(Arc::clone(&store) as Arc<dyn CredentialStore>, sealer);
        (creds, store)
    }

    fn org(name: &str) -> OrgId {
        OrgId::new(name.to_owned())
    }

    #[tokio::test]
    async fn roles_row_is_created_once_and_a_second_call_returns_the_same_row() {
        let (creds, store) = creds(KEY_A).await;
        let acme = org("acme");
        let role = role_name(&acme, "stair_owner", RoleKind::Writer);

        let first = ensure_row(&creds, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");
        let second = ensure_row(&creds, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");

        assert_eq!(first, second);
        assert!(first.verifier.starts_with("SCRAM-SHA-256$4096:"));
        assert_eq!(first.key_id, creds.sealer.id());
        assert_eq!(store.all_roles().await.expect("rows").len(), 1);
    }

    #[tokio::test]
    async fn roles_row_of_another_org_stops_permanent_naming_the_role() {
        let (creds, _store) = creds(KEY_A).await;
        let (acme, beta) = (org("acme"), org("beta"));
        let role = role_name(&acme, "stair_owner", RoleKind::Writer);
        ensure_row(&creds, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");

        let stolen = ensure_row(&creds, &beta, RoleKind::Writer, &role)
            .await
            .expect("row of acme");

        assert_eq!(stolen.org, acme, "the stored row wins");
        let refused = confirmed_row(&creds, &beta, RoleKind::Writer, &role)
            .await
            .expect_err("mismatch");
        assert!(matches!(&refused, OrgFailure::Permanent { object, .. } if *object == role));
    }

    #[tokio::test]
    async fn roles_row_sealed_under_another_key_stops_permanent_and_is_never_replaced() {
        let (old, store) = creds(KEY_A).await;
        let acme = org("acme");
        let role = role_name(&acme, "stair_owner", RoleKind::Writer);
        let before = ensure_row(&old, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");
        let new_key = Credentials::new(
            Arc::clone(&store) as Arc<dyn CredentialStore>,
            Arc::new(sealer(KEY_B)),
        );

        let refused = confirmed_row(&new_key, &acme, RoleKind::Writer, &role)
            .await
            .expect_err("undecryptable");

        assert!(
            matches!(&refused, OrgFailure::Permanent { object, reason } if *object == role && *reason == ROW_UNOPENABLE)
        );
        assert_eq!(store.role(&role).await.expect("read"), Some(before));
    }

    #[tokio::test]
    async fn roles_query_token_is_inserted_once_per_org() {
        let (creds, store) = creds(KEY_A).await;
        let acme = org("acme");

        ensure_query_token(&creds, &acme).await.expect("first");
        let first = store.query_tokens().await.expect("rows");
        ensure_query_token(&creds, &acme).await.expect("second");

        assert_eq!(store.query_tokens().await.expect("rows"), first);
        let plain = creds
            .sealer
            .open(
                &first[0].key_id,
                &query_token_context("acme"),
                &first[0].sealed,
            )
            .expect("opens");
        assert_eq!(first[0].hash, sha256(plain.expose()));
    }

    #[test]
    fn roles_statements_carry_the_verifier_and_never_the_password() {
        let verifier = scram_verifier("hunter2-hunter2", &[7u8; SALT_BYTES]);

        for kind in [
            RoleKind::Writer,
            RoleKind::TableApi,
            RoleKind::Egress,
            RoleKind::Relay,
        ] {
            for exists in [false, true] {
                let statements = render_login(
                    kind,
                    "stair_acme_db",
                    "stair_acme_x",
                    LoginPassword::Verifier(&verifier),
                    exists,
                )
                .expect("renders");
                let text: String = statements
                    .iter()
                    .map(Statement::sql)
                    .collect::<Vec<_>>()
                    .join(";");
                assert!(
                    text.contains("PASSWORD 'SCRAM-SHA-256$4096:"),
                    "{kind:?} {exists}: {text}"
                );
                assert!(!text.contains("hunter2"), "{kind:?} {exists}");
            }
        }
    }

    #[tokio::test]
    async fn role_password_mode_picks_the_verifier_or_the_opened_password_in_every_login_statement()
    {
        let (creds, _store) = creds(KEY_A).await;
        let acme = org("acme");
        for kind in [
            RoleKind::Writer,
            RoleKind::TableApi,
            RoleKind::Egress,
            RoleKind::Relay,
        ] {
            let role = role_name(&acme, "stair_owner", kind);
            let (row, opened) = confirmed_row(&creds, &acme, kind, &role)
                .await
                .expect("row");
            for exists in [false, true] {
                let login = |mode| {
                    let password = login_password(mode, &row, &opened);
                    render_login(kind, "stair_acme_db", &role, password, exists).expect("renders")
                };

                let verifier = login(PasswordMode::Verifier);
                let plaintext = login(PasswordMode::Plaintext);

                let (verifier, plaintext) = (verifier[0].sql(), plaintext[0].sql());
                assert!(
                    verifier.ends_with(&format!("PASSWORD '{}'", row.verifier)),
                    "{kind:?} {exists}"
                );
                assert!(
                    plaintext.ends_with(&format!("PASSWORD '{}'", opened.expose())),
                    "{kind:?} {exists}"
                );
                assert!(!plaintext.contains("SCRAM-SHA-256$"), "{kind:?} {exists}");
            }
        }
    }

    #[tokio::test]
    async fn role_password_plaintext_never_reaches_a_refusal_or_a_debug_line() {
        let (creds, _store) = creds(KEY_A).await;
        let acme = org("acme");
        let role = role_name(&acme, "stair_owner", RoleKind::Writer);
        let (row, _) = confirmed_row(&creds, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");
        let refused_value = Secret::new("marker\\value".to_owned());
        let password = login_password(PasswordMode::Plaintext, &row, &refused_value);

        let refusal = render_login(RoleKind::Writer, "db", &role, password, false)
            .expect_err("a backslash is refused");
        let failure = fail(&role, refusal);

        for shown in [
            format!("{password:?}"),
            format!("{password}"),
            format!("{failure:?}"),
        ] {
            assert!(!shown.contains("marker"), "{shown}");
        }
    }

    #[test]
    fn roles_writer_statement_creates_or_alters_and_only_the_follow_up_grant_names_admin() {
        let verifier = "SCRAM-SHA-256$4096:salt$stored:server";

        let create = render_login(
            RoleKind::Writer,
            "db",
            "w",
            LoginPassword::Verifier(verifier),
            false,
        )
        .expect("create");
        let alter = render_login(
            RoleKind::Writer,
            "db",
            "w",
            LoginPassword::Verifier(verifier),
            true,
        )
        .expect("alter");
        let table_api = render_login(
            RoleKind::TableApi,
            "db",
            "t",
            LoginPassword::Verifier(verifier),
            false,
        )
        .expect("create");

        assert_eq!(
            create[0].sql(),
            format!("CREATE ROLE \"w\" LOGIN PASSWORD '{verifier}'")
        );
        assert_eq!(
            alter[0].sql(),
            format!("ALTER ROLE \"w\" WITH LOGIN PASSWORD '{verifier}'")
        );
        assert_eq!((create.len(), alter.len(), table_api.len()), (1, 1, 1));
        let grant = |kind: RoleKind, role: &str, admin: bool| -> String {
            render_membership(kind, role, "o", admin)
                .expect("grant")
                .sql()
                .to_owned()
        };
        assert_eq!(
            grant(RoleKind::Writer, "w", false),
            "GRANT \"w\" TO \"o\" WITH INHERIT FALSE, SET TRUE"
        );
        assert_eq!(
            grant(RoleKind::Writer, "w", true),
            "GRANT \"w\" TO \"o\" WITH ADMIN OPTION, INHERIT FALSE, SET TRUE"
        );
        assert_eq!(
            grant(RoleKind::Relay, "r", true),
            "GRANT \"r\" TO \"o\" WITH ADMIN OPTION, INHERIT FALSE, SET FALSE"
        );
        assert!(render_membership(RoleKind::Writer, "w", "o\"; DROP", false).is_err());
        assert!(render_membership(RoleKind::Writer, "w\"; DROP", "o", true).is_err());
        assert!(
            render_login(
                RoleKind::Writer,
                "db",
                "w\"; DROP",
                LoginPassword::Verifier(verifier),
                false
            )
            .is_err()
        );
        // A verifier that would close the literal is escaped, or refused when it holds a backslash.
        let quoted = render_login(
            RoleKind::Writer,
            "db",
            "w",
            LoginPassword::Verifier("a'; DROP ROLE o; --"),
            true,
        )
        .expect("quote is escaped");
        assert_eq!(
            quoted[0].sql(),
            "ALTER ROLE \"w\" WITH LOGIN PASSWORD 'a''; DROP ROLE o; --'"
        );
        assert!(
            render_login(
                RoleKind::TableApi,
                "db",
                "t",
                LoginPassword::Verifier("a\\b"),
                true
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn roles_drop_deletes_the_row_only_after_the_statement_succeeds() {
        let (creds, store) = creds(KEY_A).await;
        let acme = org("acme");
        let role = role_name(&acme, "stair_owner", RoleKind::Relay);
        ensure_row(&creds, &acme, RoleKind::Relay, &role)
            .await
            .expect("row");

        let failed = drop_role_then_row(&creds, &role, async {
            Err(permanent(&role, "drop refused"))
        })
        .await;
        assert!(failed.is_err());
        assert!(
            store.role(&role).await.expect("read").is_some(),
            "a failed drop keeps the row"
        );

        drop_role_then_row(&creds, &role, async { Ok(()) })
            .await
            .expect("dropped");
        assert!(store.role(&role).await.expect("read").is_none());
    }

    #[tokio::test]
    async fn roles_drop_database_deletes_every_org_row_only_after_it_succeeds() {
        let (creds, store) = creds(KEY_A).await;
        let acme = org("acme");
        let role = role_name(&acme, "stair_owner", RoleKind::Writer);
        ensure_row(&creds, &acme, RoleKind::Writer, &role)
            .await
            .expect("row");
        ensure_query_token(&creds, &acme).await.expect("token");

        let failed = drop_org_then_rows(&creds, &acme, async {
            Err(permanent("db", "drop refused"))
        })
        .await;
        assert!(failed.is_err());
        assert_eq!(store.all_roles().await.expect("rows").len(), 1);

        drop_org_then_rows(&creds, &acme, async { Ok(()) })
            .await
            .expect("dropped");
        assert!(store.all_roles().await.expect("rows").is_empty());
        assert!(store.query_tokens().await.expect("rows").is_empty());
    }
}
