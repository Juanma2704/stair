// SPDX-License-Identifier: Apache-2.0
//! P13.13: each project's app database login (E1 to E4) and the attacks on ending its access,
//! live.
//!
//! `login` and `provision` are private modules of the controller library, so this target compiles
//! them from source, as `live_provision` does. The operator Postgres and its variables are the
//! ones `live_provision` names. The owning role is not a superuser.
//!
//! These tests close every database of the server to `PUBLIC`, and close every project's login.
//! Run them one at a time, on a server of their own:
//!
//! ```text
//! cargo test -p stair-controller --test live_login -- --ignored --test-threads=1
//! ```

#![allow(dead_code)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use stair_bridge::app_login::AppLogin;
use stair_bridge::provision::{ColumnDdl, PgRelation as RelationName};
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, PgConfig, PgSchema, PgSession, Secret, SecretName,
    SslMode, WriteError,
};
use stair_catalog::{
    ColdProjection, ColumnId, ColumnLabel, DerivationOrigin, DerivationRoute, FrozenColumn,
    FrozenSchema, FrozenType, OrgId, RowClass, SchemaVersion, TableId, TableMeta, TablePlacement,
};
use stair_log::MemLog;
use uuid::Uuid;

mod config {
    pub use stair_controller::config::{OrgDbAdmin, PasswordMode, PublicAddress};
}
mod deployment {
    pub use stair_controller::Deployment;
}
mod install {
    pub use stair_controller::install::*;
}
mod credentials {
    pub use stair_controller::credentials::{
        Credentials, Sealer, query_token_context, random_hex, role_context,
    };
}
#[allow(dead_code)]
#[path = "../src/column_types.rs"]
mod column_types;
#[path = "../src/names/storage.rs"]
mod storage_names;
mod names {
    pub(crate) use crate::storage_names as storage;
}
#[path = "../src/table/layout.rs"]
mod layout_map;
mod table {
    pub(crate) use crate::layout_map as layout;
}
#[allow(unused_imports)]
#[path = "../src/provision/mod.rs"]
mod provision;

#[path = "../src/login/mod.rs"]
mod login;

use config::{OrgDbAdmin, PublicAddress};
use login::{DatabaseLogins, LoginError, LoginState, NoLogin};
use provision::app_objects::{self, AppBody, AppColumn, AppTable};
use provision::steps::drop_org_database;
use provision::{
    DeclaredKind, DeclaredTable, OrgFailure, OrgPlan, PublishFailed, RunLogKind, TableOutcome,
    TablePublisher, apply_org, stop_at,
};

const CREDENTIAL_KEY: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("blocked: {name} is not set"))
}

/// One in-memory catalog and one credential key for the test process, on a runtime of its own,
/// so that each test's runtime may end without taking it down.
fn credentials() -> credentials::Credentials {
    static HELD: std::sync::OnceLock<credentials::Credentials> = std::sync::OnceLock::new();
    HELD.get_or_init(|| {
        std::thread::spawn(|| {
            let runtime = Box::leak(Box::new(tokio::runtime::Runtime::new().expect("runtime")));
            let store = runtime
                .block_on(stair_catalog::SqlJobSpecStore::connect(
                    stair_catalog::CatalogStoreBackend::Mem,
                ))
                .expect("an in-memory catalog always connects");
            let dir = std::env::temp_dir().join(format!("stair-live-key-{}", std::process::id()));
            std::fs::create_dir_all(&dir).expect("key dir");
            std::fs::write(dir.join("credential-key"), CREDENTIAL_KEY).expect("key file");
            let sealer = stair_controller::credentials::Sealer::from_secrets(
                &stair_bridge::SecretSource::with_root(&dir),
            )
            .expect("key");
            credentials::Credentials::new(Arc::new(store), Arc::new(sealer))
        })
        .join()
        .expect("credential setup")
    })
    .clone()
}

fn admin() -> OrgDbAdmin {
    OrgDbAdmin {
        host: var("STAIR_ORG_PG_HOST"),
        port: var("STAIR_ORG_PG_PORT").parse().expect("port"),
        user: var("STAIR_ORG_PG_USER"),
        password: SecretName::parse(&var("STAIR_ORG_PG_PASSWORD_SECRET")).expect("secret name"),
        ssl_mode: SslMode::Disabled,
        maintenance_database: "postgres".into(),
        password_mode: stair_controller::config::PasswordMode::Verifier,
        deployment: stair_controller::Deployment::Cloud,
        credentials: Some(credentials()),
        install: Arc::new(stair_controller::NoInstallHook),
        lead: None,
    }
}

/// The server's own address, on this machine, so a string signs in as it is.
fn address() -> PublicAddress {
    PublicAddress {
        host: var("STAIR_ORG_PG_HOST"),
        port: var("STAIR_ORG_PG_PORT").parse().expect("port"),
    }
}

fn logins() -> DatabaseLogins {
    logins_with_catalog(None)
}

/// A controller whose catalog is in the database `catalog` of a Postgres.
fn logins_with_catalog(catalog: Option<&str>) -> DatabaseLogins {
    DatabaseLogins::new(
        admin(),
        Some(address()),
        None,
        true,
        catalog.map(str::to_owned),
    )
}

/// Gives `template1` back to the superuser that made the server, closes it and drops the
/// vendor's role of [`template1_as_neons`]. A `cloud_admin` that stays breaks `live_app_login`.
async fn restore_template1() {
    let mut su = superuser(None).await;
    let maker = cell(&mut su, "SELECT rolname::text FROM pg_roles WHERE oid = 10").await;
    execute(
        &mut su,
        &format!("ALTER DATABASE template1 OWNER TO \"{maker}\""),
    )
    .await;
    execute(&mut su, "REVOKE CONNECT ON DATABASE template1 FROM PUBLIC").await;
    execute(&mut su, "DROP ROLE IF EXISTS cloud_admin").await;
    su.close().await;
}

/// `template1` as Neon has it: owned by `cloud_admin` and open to every login.
async fn template1_as_neons() {
    let mut su = superuser(None).await;
    execute(&mut su, "ALTER DATABASE template1 OWNER TO cloud_admin").await;
    execute(&mut su, "GRANT CONNECT ON DATABASE template1 TO PUBLIC").await;
    su.close().await;
}

async fn superuser(database: Option<&str>) -> PgSession {
    let mut config = PgConfig::from_url(&var("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
    if let Some(database) = database {
        database.clone_into(&mut config.database);
    }
    config.connect().await.expect("setup session")
}

async fn execute(session: &mut PgSession, sql: &str) {
    if let Err(err) = session.execute(sql).await {
        panic!("{sql}: {err} {}", err.sqlstate());
    }
}

async fn cell(session: &mut PgSession, sql: &str) -> String {
    session
        .query_rows_text(sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {}", err.sqlstate()))
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten())
        .unwrap_or_default()
}

/// What the operator does once: no database of the server takes a connection from every role.
async fn close_server() {
    let mut su = superuser(None).await;
    let open = su
        .query_rows_text(
            "SELECT d.datname FROM pg_database d WHERE d.datallowconn AND EXISTS (SELECT 1 FROM \
             aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a \
             WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT')",
        )
        .await
        .expect("open databases");
    for name in open.into_iter().filter_map(|row| row.into_iter().next()?) {
        execute(
            &mut su,
            &format!("REVOKE CONNECT ON DATABASE \"{name}\" FROM PUBLIC"),
        )
        .await;
    }
    execute(
        &mut su,
        &format!(
            "GRANT CONNECT ON DATABASE postgres TO {}",
            var("STAIR_ORG_PG_USER")
        ),
    )
    .await;
    su.close().await;
}

struct NoPublish;

impl TablePublisher for NoPublish {
    async fn table_done(
        &mut self,
        _: &DeclaredTable,
        _: &TableOutcome,
    ) -> Result<(), PublishFailed> {
        Ok(())
    }

    async fn run_log_done(&mut self, _: RunLogKind) {}
}

fn far() -> Instant {
    Instant::now() + Duration::from_secs(120)
}

fn schema(table_id: TableId) -> FrozenSchema {
    let one = std::num::NonZeroU32::new(1).expect("one");
    FrozenSchema {
        table_id,
        schema_version: SchemaVersion(one),
        base_schema_version: None,
        max_column_id: ColumnId(1),
        columns: vec![FrozenColumn {
            id: ColumnId(1),
            name: ColumnLabel("id".to_owned()),
            ty: FrozenType::Bigint,
            nullable: false,
            parse_presence: None,
            position: None,
            added_in: SchemaVersion(one),
            dropped_in: None,
            retyped_from: None,
            type_history: Vec::new(),
            cold: ColdProjection::Mapped,
        }],
        table: TableMeta {
            class: RowClass::Keyed,
            placement: TablePlacement::HotOnly,
            key: vec![ColumnId(1)],
            upsert: Vec::new(),
            record_id_inputs: Vec::new(),
            time_column: None,
            partition: None,
        },
        origin: DerivationOrigin {
            route: DerivationRoute::Fixed,
            engine: None,
            evidence: None,
            inputs: Vec::new(),
            temporal: None,
        },
    }
}

/// A project with the Operational table `tasks (id bigint)`, prepared as an apply prepares it
/// up to the login's own step: the database, and the login, closed, with its view.
struct Project {
    org: OrgId,
    login: AppLogin,
}

impl Project {
    async fn new(label: &str) -> Project {
        close_server().await;
        let org = OrgId::new(format!("p1313-{}-{label}", std::process::id()));
        let table_id = TableId(Uuid::from_u128(1));
        let relation = names::storage::operational_relation(table_id);
        let plan = OrgPlan {
            org: org.clone(),
            tables: vec![DeclaredTable {
                name: "tasks".to_owned(),
                table_id,
                definition_version: 1,
                kind: DeclaredKind::Operational {
                    schema: schema(table_id),
                    relation: relation.clone(),
                    synced: None,
                },
                indexes: Vec::new(),
                dataset: stair_org::names::Dataset::default_dataset(),
                old_spelling: false,
            }],
            cdc: None,
            egress: false,
            outputs: Vec::new(),
            first_admin: None,
            output_grant: None,
        };
        let pg = admin();
        apply_org(&plan, &pg, &MemLog::new(6), false, far(), &mut NoPublish)
            .await
            .expect("apply");
        let tables = [AppTable {
            id: table_id,
            label: ObjectName::new("tasks"),
            columns: vec![AppColumn {
                id: 1,
                ddl: ColumnDdl {
                    name: ColumnName::new("id"),
                    ty: LogicalType::BigInt,
                    nullable: false,
                },
            }],
            body: AppBody::Operational {
                relation: RelationName {
                    schema: PgSchema::new(relation.schema).expect("schema"),
                    table: ObjectName::new(relation.table),
                },
                takes_writes: true,
            },
        }];
        app_objects::apply(&pg, &org, &tables, None)
            .await
            .expect("objects");
        Project {
            login: AppLogin::of(&org),
            org,
        }
    }

    /// The string stair shows.
    async fn string(&self) -> Secret<String> {
        match logins()
            .state(&self.org, "user:admin")
            .await
            .expect("state")
        {
            LoginState::Ready { url, .. } => url,
            LoginState::None(why) => panic!("no string: {why}"),
        }
    }

    async fn why_none(&self, logins: &DatabaseLogins) -> NoLogin {
        match logins.state(&self.org, "user:admin").await.expect("state") {
            LoginState::Ready { .. } => panic!("a string"),
            LoginState::None(why) => why,
        }
    }

    async fn change(&self) -> Result<Secret<String>, LoginError> {
        match logins().change_password(&self.org, "user:admin").await? {
            LoginState::Ready { url, read } => {
                assert_eq!(
                    read, None,
                    "a change reads nothing in the project's database"
                );
                Ok(url)
            }
            LoginState::None(why) => panic!("no string: {why}"),
        }
    }

    /// `rolcanlogin` of the login, or empty when there is no role.
    async fn can_sign_in(&self) -> String {
        let mut su = superuser(None).await;
        let found = cell(
            &mut su,
            &format!(
                "SELECT rolcanlogin::text FROM pg_roles WHERE rolname = '{}'",
                self.login.role()
            ),
        )
        .await;
        su.close().await;
        found
    }

    /// Ends what the test made, as a destroyed project ends.
    async fn drop(self) {
        drop_org_database(&admin(), &self.org)
            .await
            .expect("drop database");
        assert_eq!(self.can_sign_in().await, "", "the role goes with it");
    }
}

/// A plain connection with a connection string, as an app or an attacker makes it.
async fn sign_in(url: &Secret<String>) -> Result<PgSession, WriteError> {
    PgConfig::from_url(url.expose())
        .expect("a connection string")
        .connect()
        .await
}

async fn signs_in(url: &Secret<String>) -> bool {
    match sign_in(url).await {
        Ok(mut session) => {
            execute(&mut session, "SELECT count(*) FROM public.tasks").await;
            session.close().await;
            true
        }
        Err(_) => false,
    }
}

/// Whether the server ended the connection.
async fn ended(session: &mut PgSession) -> bool {
    session.execute("SELECT 1").await.is_err()
}

/// V24, E1: a controller that stops at each step of opening a login leaves it closed, and the
/// next apply opens it.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_an_opening_cut_at_each_step_is_finished_by_the_next_apply() {
    for (label, point) in [
        ("cut1", stop_at::Point::LoginChecked),
        ("cut2", stop_at::Point::LoginStored),
    ] {
        let project = Project::new(label).await;
        let logins = logins();
        stop_at::arm(project.login.database(), point);

        let cut = logins.ensure(&project.org).await;
        assert_eq!(cut, Err(NoLogin::Failed("stopped".to_owned())), "{point:?}");
        assert_eq!(project.can_sign_in().await, "false", "{point:?}");
        assert_eq!(project.why_none(&logins).await, NoLogin::NextDeploy);

        logins.ensure(&project.org).await.expect("the next apply");
        let url = project.string().await;
        assert!(signs_in(&url).await, "{point:?}");

        // An apply that runs again keeps the string, and ends no connection.
        let mut app = sign_in(&url).await.expect("app");
        logins.ensure(&project.org).await.expect("again");
        assert_eq!(project.string().await.expose(), url.expose());
        assert!(!ended(&mut app).await);
        app.close().await;
        project.drop().await;
    }
}

/// V23, D1: one bad fact at a time keeps the login closed; with none it opens.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_one_bad_fact_at_a_time_keeps_the_login_closed() {
    let project = Project::new("facts").await;
    let org = &project.org;
    let open_name = format!("p1313_open_{}", std::process::id());

    // A database open to `PUBLIC`.
    let mut su = superuser(None).await;
    execute(&mut su, &format!("CREATE DATABASE {open_name}")).await;
    let with_open = logins();
    let named = NoLogin::OpenDatabase(open_name.clone());
    assert_eq!(with_open.ensure(org).await, Err(named.clone()));
    assert!(named.warning().contains(&open_name), "{}", named.warning());
    assert_eq!(project.why_none(&with_open).await, named);
    assert!(matches!(
        with_open.change_password(org, "user:admin").await,
        Err(LoginError::Refused(NoLogin::OpenDatabase(_)))
    ));
    assert_eq!(project.can_sign_in().await, "false");
    execute(&mut su, &format!("DROP DATABASE {open_name}")).await;

    // A full server.
    let mut taken = Vec::new();
    let mut full = PgConfig::from_url(&var("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
    "template1".clone_into(&mut full.database);
    while taken.len() < 500 {
        match full.connect().await {
            Ok(session) => taken.push(session),
            Err(err) => {
                assert_eq!(err.sqlstate(), "53300");
                break;
            }
        }
    }
    let refused = logins().ensure(org).await;
    assert!(matches!(refused, Err(NoLogin::Failed(_))), "{refused:?}");
    for session in taken {
        session.close().await;
    }
    while cell(
        &mut su,
        "SELECT count(*)::text FROM pg_stat_activity WHERE datname = 'template1'",
    )
    .await
        != "0"
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(project.can_sign_in().await, "false");

    // No address, and no enforced authorization: an apply leaves the login as it is.
    for (logins, why) in [
        (
            DatabaseLogins::new(admin(), None, None, true, None),
            NoLogin::NoAddress,
        ),
        (
            DatabaseLogins::new(admin(), Some(address()), None, false, None),
            NoLogin::NotEnforced,
        ),
    ] {
        assert_eq!(logins.ensure(org).await, Ok(()));
        assert_eq!(project.why_none(&logins).await, why);
        assert!(matches!(
            logins.change_password(org, "user:admin").await,
            Err(LoginError::Refused(refused)) if refused == why
        ));
        assert_eq!(project.can_sign_in().await, "false");
    }

    // None of them.
    let sound = logins();
    assert_eq!(sound.ensure(org).await, Ok(()));
    assert!(signs_in(&project.string().await).await);
    su.close().await;
    project.drop().await;
}

/// V37: a vendor's `template1` keeps the login closed when the catalog has that name, and only
/// then. Without it a project is made while a session is in `template1`, so from `template0`.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_vendors_template1_stops_a_login_only_when_stair_uses_it() {
    restore_template1().await;
    let mut su = superuser(None).await;
    execute(&mut su, "CREATE ROLE cloud_admin").await;
    su.close().await;

    // In a task of its own, so that a failure restores the server too.
    let case = tokio::task::spawn_blocking(|| {
        tokio::runtime::Handle::current().block_on(async {
            let project = Project::new("vendor").await;
            template1_as_neons().await;
            let used = logins_with_catalog(Some("template1"));
            let why = NoLogin::VendorDatabase("template1".to_owned());
            assert_eq!(used.ensure(&project.org).await, Err(why.clone()));
            assert_eq!(project.why_none(&used).await, why);
            assert!(matches!(
                used.change_password(&project.org, "user:admin").await,
                Err(LoginError::Refused(refused)) if refused == why
            ));
            assert_eq!(project.can_sign_in().await, "false");

            let free = logins();
            assert_eq!(free.ensure(&project.org).await, Ok(()));
            assert!(signs_in(&project.string().await).await);

            let mut held = superuser(Some("template1")).await;
            let second = Project::new("vendor2").await;
            template1_as_neons().await;
            assert_eq!(free.ensure(&second.org).await, Ok(()));
            assert!(signs_in(&second.string().await).await);
            execute(&mut held, "SELECT 1").await;
            held.close().await;
            second.drop().await;
            project.drop().await;
        });
    })
    .await;
    restore_template1().await;
    case.expect("the case");
}

/// V25, E2: a controller that stops at each step of a change leaves at most one password that
/// works, and the string that stair shows works after the next change or apply.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_change_cut_at_each_step_ends_with_the_shown_password() {
    let project = Project::new("e2").await;
    logins().ensure(&project.org).await.expect("open");

    for point in [
        stop_at::Point::PasswordStored,
        stop_at::Point::LoginClosed,
        stop_at::Point::ConnectionsEnded,
    ] {
        for by_apply in [true, false] {
            let before = project.string().await;
            let mut old = sign_in(&before).await.expect("app");
            stop_at::arm(project.login.database(), point);
            let cut = project.change().await;
            assert!(matches!(cut, Err(LoginError::Failed(_))), "{point:?}");
            // Before the close the login is as it was; from it on nobody signs in.
            let as_it_was = point == stop_at::Point::PasswordStored;
            assert_eq!(signs_in(&before).await, as_it_was, "{point:?}");
            assert_eq!(
                project.can_sign_in().await,
                as_it_was.to_string(),
                "{point:?}"
            );

            let after = if by_apply {
                logins().ensure(&project.org).await.expect("apply");
                project.string().await
            } else {
                project.change().await.expect("the next change")
            };
            assert_ne!(after.expose(), before.expose());
            assert!(signs_in(&after).await, "{point:?} {by_apply}");
            assert!(!signs_in(&before).await, "{point:?} {by_apply}");
            if by_apply {
                // An apply ends no connection.
                old.close().await;
            } else {
                assert!(ended(&mut old).await, "{point:?}");
            }
        }
    }
    project.drop().await;
}

/// DL-5: a public address that no string can be made for does not keep an admin from shutting
/// out a string that was handed out before.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_change_runs_when_no_string_can_be_made() {
    let project = Project::new("noref").await;
    logins().ensure(&project.org).await.expect("open");
    let before = project.string().await;
    let mut old = sign_in(&before).await.expect("app");
    let pooler = PublicAddress {
        host: "aws-0.pooler.supabase.com".to_owned(),
        port: 5432,
    };
    let unnamed = DatabaseLogins::new(admin(), Some(pooler), None, true, None);

    let changed = unnamed
        .change_password(&project.org, "user:admin")
        .await
        .expect("change");

    assert!(matches!(changed, LoginState::None(NoLogin::NoProjectRef)));
    assert!(!signs_in(&before).await);
    assert!(ended(&mut old).await);
    assert!(signs_in(&project.string().await).await);
    project.drop().await;
}

/// V25: two changes at once, beside an apply, leave one password, and it is the shown one.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_two_changes_and_an_apply_at_once_leave_one_password() {
    let project = Project::new("twice").await;
    logins().ensure(&project.org).await.expect("open");

    for _ in 0..10 {
        let ensure = logins();
        let (first, second, applied) = tokio::join!(
            project.change(),
            project.change(),
            ensure.ensure(&project.org)
        );
        applied.expect("apply");
        let (first, second) = (first.expect("first"), second.expect("second"));
        let shown = project.string().await;
        assert!(signs_in(&shown).await);
        for url in [&first, &second] {
            assert_eq!(signs_in(url).await, url.expose() == shown.expose());
        }
        assert!(first.expose() == shown.expose() || second.expose() == shown.expose());
    }
    project.drop().await;
}

/// V26: after a change answered, nothing that the old password opened has an effect.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_after_a_change_nothing_of_the_old_password_has_an_effect() {
    let project = Project::new("attack").await;
    logins().ensure(&project.org).await.expect("open");
    let url = project.string().await;

    // Settings that the login makes for itself, on the role and on the database.
    let mut idle = sign_in(&url).await.expect("idle");
    execute(
        &mut idle,
        "ALTER ROLE CURRENT_USER SET statement_timeout = 1234",
    )
    .await;
    execute(
        &mut idle,
        &format!(
            "ALTER ROLE CURRENT_USER IN DATABASE {} SET search_path = pg_temp",
            project.login.database()
        ),
    )
    .await;
    let mut prepared = sign_in(&url).await.expect("prepared");
    execute(
        &mut prepared,
        "PREPARE one AS SELECT count(*) FROM public.tasks",
    )
    .await;
    execute(&mut prepared, "SET ROLE NONE").await;
    let mut cursor = sign_in(&url).await.expect("cursor");
    execute(&mut cursor, "BEGIN").await;
    execute(
        &mut cursor,
        "DECLARE rows CURSOR FOR SELECT id FROM public.tasks",
    )
    .await;

    // A loop that writes, and one that gives the login another password, each committing.
    let mut writer = sign_in(&url).await.expect("writer");
    let writing = tokio::spawn(async move {
        writer
            .execute(
                "DO $$ BEGIN LOOP INSERT INTO public.tasks \
                 SELECT coalesce(max(id), 0) + 1 FROM public.tasks; \
                 COMMIT; PERFORM pg_sleep(0.01); END LOOP; END $$",
            )
            .await
    });
    let mut changer = sign_in(&url).await.expect("changer");
    let changing = tokio::spawn(async move {
        // Beside stair's change Postgres refuses one of the two: the loop goes on.
        changer
            .execute(
                "DO $$ BEGIN LOOP \
                 BEGIN ALTER ROLE CURRENT_USER PASSWORD 'p1313mine'; \
                 EXCEPTION WHEN internal_error THEN NULL; END; \
                 COMMIT; END LOOP; END $$",
            )
            .await
    });
    let mut su = superuser(Some(project.login.database())).await;
    let count = "SELECT count(*)::text FROM public.tasks";
    let mine = Secret::new(url.expose().replace(password_of(&url), "p1313mine"));
    // Both loops are at work: rows come, and the other password signs in.
    while cell(&mut su, count).await == "0" || !signs_in(&mine).await {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!writing.is_finished() && !changing.is_finished());

    let changed = project.change().await.expect("change");

    let after = cell(&mut su, count).await;
    assert_eq!(
        cell(
            &mut su,
            &format!(
                "SELECT count(*)::text FROM pg_stat_activity WHERE usename = '{}'",
                project.login.role()
            )
        )
        .await,
        "0"
    );
    for (name, session) in [
        ("idle", &mut idle),
        ("prepared", &mut prepared),
        ("cursor", &mut cursor),
    ] {
        assert!(ended(session).await, "{name}");
    }
    assert!(writing.await.expect("task").is_err());
    assert!(changing.await.expect("task").is_err());
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(cell(&mut su, count).await, after, "no row after the answer");

    assert!(!signs_in(&url).await);
    assert!(!signs_in(&mine).await);
    let mut app = sign_in(&changed).await.expect("the new string");
    assert_eq!(cell(&mut app, "SHOW statement_timeout").await, "0");
    assert_eq!(
        cell(&mut app, "SHOW search_path").await,
        "\"$user\", public"
    );
    app.close().await;
    su.close().await;
    project.drop().await;
}

/// The password inside a connection string.
fn password_of(url: &Secret<String>) -> &str {
    url.expose()
        .split_once('@')
        .and_then(|(before, _)| before.rsplit_once(':'))
        .expect("a password")
        .1
}

/// V28: a change ends the connections of this login only.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_change_ends_no_connection_but_the_logins() {
    let project = Project::new("mine").await;
    let other = Project::new("other").await;
    for project in [&project, &other] {
        logins().ensure(&project.org).await.expect("open");
    }
    // stair's own roles in the project's database, as the writer and the Table API connect.
    let mut held = Vec::new();
    let creds = credentials();
    let roles = names::storage::org_roles(&project.org, &var("STAIR_ORG_PG_USER"));
    for role in [&roles.writer, &roles.table_api] {
        let row = creds
            .store
            .role(role)
            .await
            .expect("catalog")
            .expect("role");
        let password = creds
            .sealer
            .open(&row.key_id, &credentials::role_context(role), &row.sealed)
            .expect("open");
        let pg = admin();
        let config = PgConfig::new(
            pg.host.as_str(),
            pg.port,
            role.as_str(),
            password,
            project.login.database(),
        );
        held.push(config.connect_provisioned().await.expect("stair's role"));
    }
    // The owning role, as an apply and the relay hold sessions, and another project's login.
    let pg = admin();
    let password = stair_bridge::SecretSource::from_env()
        .resolve(&pg.password)
        .expect("owner secret");
    held.push(
        provision::steps::open(&pg, &password, project.login.database())
            .await
            .expect("owner"),
    );
    held.push(sign_in(&other.string().await).await.expect("other login"));

    project.change().await.expect("change");

    for session in &mut held {
        assert!(!ended(session).await);
    }
    for session in held {
        session.close().await;
    }
    project.drop().await;
    other.drop().await;
}

/// V27, D8: stair sets no limit on connections or time.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_the_login_has_no_limit_of_connections_or_time() {
    let project = Project::new("limits").await;
    logins().ensure(&project.org).await.expect("open");
    let url = project.string().await;
    let mut su = superuser(None).await;
    assert_eq!(
        cell(
            &mut su,
            &format!(
                "SELECT rolconnlimit::text || ' ' || (rolconfig IS NULL)::text \
                 FROM pg_roles WHERE rolname = '{}'",
                project.login.role()
            )
        )
        .await,
        "-1 true"
    );

    let mut held = Vec::new();
    for _ in 0..30 {
        held.push(sign_in(&url).await.expect("one of 30"));
    }
    let mut long = held.pop().expect("long");
    let mut idle = held.pop().expect("idle");
    execute(&mut idle, "BEGIN").await;
    execute(&mut idle, "INSERT INTO tasks VALUES (1)").await;
    let ((), ()) = tokio::join!(
        execute(&mut long, "SELECT pg_sleep(40)"),
        tokio::time::sleep(Duration::from_secs(70))
    );
    execute(&mut idle, "COMMIT").await;
    for session in &mut held {
        assert!(!ended(session).await);
    }
    for session in held.into_iter().chain([long, idle]) {
        session.close().await;
    }
    su.close().await;
    project.drop().await;
}

/// E3: without the address every login is closed, and the passwords stay.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_without_the_address_every_login_is_closed() {
    let projects = [Project::new("gone1").await, Project::new("gone2").await];
    let mut held = Vec::new();
    for project in &projects {
        logins().ensure(&project.org).await.expect("open");
        let url = project.string().await;
        let session = sign_in(&url).await.expect("app");
        held.push((url, session));
    }

    login::close_every_login(&admin()).await;

    for (url, session) in &mut held {
        assert!(ended(session).await);
        assert!(!signs_in(url).await);
    }
    // The address is back: the next apply opens the login with the same string.
    for (project, (url, _)) in projects.iter().zip(&held) {
        logins().ensure(&project.org).await.expect("apply");
        assert_eq!(project.string().await.expose(), url.expose());
        assert!(signs_in(url).await);
    }
    for project in projects {
        project.drop().await;
    }
}

/// E4: a retired project's login is closed and its password forgotten, so a change that comes
/// then does not open it.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_retired_login_is_closed_and_no_change_opens_it() {
    let project = Project::new("retired").await;
    logins().ensure(&project.org).await.expect("open");
    let url = project.string().await;
    let mut app = sign_in(&url).await.expect("app");

    for _ in 0..2 {
        logins().retire(&project.org).await.expect("retire");
    }

    assert!(ended(&mut app).await);
    assert!(!signs_in(&url).await);
    assert!(
        credentials()
            .store
            .database_login(&project.org)
            .await
            .expect("catalog")
            .is_none()
    );
    assert!(matches!(
        project.change().await,
        Err(LoginError::Refused(NoLogin::NextDeploy))
    ));
    assert_eq!(project.can_sign_in().await, "false");

    // A change that runs beside the retirement: closed afterwards, whichever comes first.
    logins().ensure(&project.org).await.expect("open again");
    let retiring = logins();
    let (_, retired) = tokio::join!(project.change(), retiring.retire(&project.org));
    retired.expect("retire");
    assert_eq!(project.can_sign_in().await, "false");
    project.drop().await;
}

/// Runs `case` with a project whose login is open and the name of a database that the case may
/// make, then removes that database, the project's and the login, also after a failure.
async fn with_a_database_of_the_test(
    label: &str,
    case: impl AsyncFnOnce(Project, String) + Send + 'static,
) {
    let project = Project::new(label).await;
    logins().ensure(&project.org).await.expect("open");
    let org = project.org.clone();
    let elsewhere = format!("p1313_left_{}_{label}", std::process::id());
    let name = elsewhere.clone();
    let ran = tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(case(project, name));
    })
    .await;
    let mut su = superuser(None).await;
    execute(
        &mut su,
        &format!("DROP DATABASE IF EXISTS {elsewhere} WITH (FORCE)"),
    )
    .await;
    su.close().await;
    drop_org_database(&admin(), &org).await.expect("clean up");
    ran.expect("the case");
}

/// Opens a new database to `PUBLIC`, makes a large object and default privileges there with the
/// login's own string, and closes the login as a destroy does first.
async fn login_leaves_objects(project: &Project, database: &str) {
    let mut su = superuser(None).await;
    execute(&mut su, &format!("CREATE DATABASE {database}")).await;
    execute(
        &mut su,
        &format!("GRANT CONNECT ON DATABASE {database} TO PUBLIC"),
    )
    .await;
    su.close().await;
    let url = project.string().await;
    let mut config = PgConfig::from_url(url.expose()).expect("a connection string");
    database.clone_into(&mut config.database);
    let mut app = config.connect().await.expect("the login");
    execute(&mut app, "SELECT lo_create(0)").await;
    execute(
        &mut app,
        "ALTER DEFAULT PRIVILEGES GRANT SELECT ON TABLES TO PUBLIC",
    )
    .await;
    app.close().await;
    logins().retire(&project.org).await.expect("retire");
}

/// The large objects and default privileges that `database` holds.
async fn left_objects(database: &str) -> String {
    let mut su = superuser(Some(database)).await;
    let found = cell(
        &mut su,
        "SELECT (SELECT count(*) FROM pg_largeobject_metadata)::text || ' ' || \
         (SELECT count(*) FROM pg_default_acl)::text",
    )
    .await;
    su.close().await;
    found
}

/// V42, D6: a destroy removes what the login left in another database, then the login.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_destroy_removes_what_the_login_left_elsewhere() {
    with_a_database_of_the_test("left", async |project, elsewhere| {
        login_leaves_objects(&project, &elsewhere).await;
        assert_eq!(left_objects(&elsewhere).await, "1 1");

        drop_org_database(&admin(), &project.org)
            .await
            .expect("destroy");

        assert_eq!(project.can_sign_in().await, "");
        assert_eq!(left_objects(&elsewhere).await, "0 0");
    })
    .await;
}

/// V43, D6: a destroy names a database that it cannot enter and keeps the login; the next one
/// ends, though the project's database is already gone.
#[tokio::test]
#[ignore = "needs STAIR_ORG_PG_*"]
async fn p1313_a_destroy_names_the_database_it_cannot_enter() {
    with_a_database_of_the_test("shut", async |project, elsewhere| {
        login_leaves_objects(&project, &elsewhere).await;
        let mut su = superuser(None).await;
        execute(
            &mut su,
            &format!("ALTER DATABASE {elsewhere} ALLOW_CONNECTIONS false"),
        )
        .await;

        let stopped = drop_org_database(&admin(), &project.org).await;
        assert!(
            matches!(&stopped, Err(OrgFailure::Permanent { object, .. }) if *object == elsewhere),
            "the error is Permanent and names {elsewhere}"
        );
        assert_eq!(project.can_sign_in().await, "false");

        execute(
            &mut su,
            &format!("ALTER DATABASE {elsewhere} ALLOW_CONNECTIONS true"),
        )
        .await;
        su.close().await;
        drop_org_database(&admin(), &project.org)
            .await
            .expect("the next destroy");
        assert_eq!(project.can_sign_in().await, "");
        assert_eq!(left_objects(&elsewhere).await, "0 0");
    })
    .await;
}
