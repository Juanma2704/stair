// SPDX-License-Identifier: Apache-2.0
//! V41 and V42: the org half of `provision::apply_org`, live.
//!
//! `provision` is a private module of the controller library, so this target
//! compiles the two provisioner files and `names/storage.rs` from source (the
//! ticket allows no `lib.rs` change). They see the library's own public
//! `config::OrgDbAdmin`.
//!
//! Needs an operator-provided disposable Postgres 16+, never production data:
//!
//! - `STAIR_ORG_PG_HOST`, `_PORT`, `_USER`, `_PASSWORD_SECRET`, `_SSLMODE`:
//!   the owning role, with `CREATEDB, CREATEROLE` and, for the CDC journeys, `REPLICATION`.
//!   It is not a superuser. The secret *name* resolves from the environment (`SecretSource`).
//! - Before the first run, as a superuser: `CREATE ROLE stair_table_reader NOLOGIN`, then
//!   `GRANT stair_table_reader, pg_signal_backend TO <owner> WITH ADMIN OPTION`. Without
//!   `pg_signal_backend` a controller refuses to start.
//! - `STAIR_ORG_PG_SETUP_URL`: a superuser URL. The tests use it only to create
//!   the operator's writer and Table API roles, to inject drift and to clean up.
//!
//! ```text
//! cargo test -p stair-controller --test live_provision -- --ignored --test-threads=1
//! ```
//!
//! Without the database a test panics `blocked`: it is not a pass.

#![allow(dead_code)]

use std::num::NonZeroU16;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use stair_bridge::{LogicalType, PgConfig, PgSession, RetryHint, SecretName, SslMode};
use stair_catalog::{
    ColdProjection, ColumnId, ColumnLabel, DerivationOrigin, DerivationRoute, FrozenColumn,
    FrozenSchema, FrozenType, OrgId, RowClass, SchemaVersion, TableId, TableMeta, TablePlacement,
    TopicName,
};
use stair_log::MemLog;
use uuid::Uuid;

mod config {
    pub use stair_controller::config::{OrgDbAdmin, PasswordMode};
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

use provision::functions::{BodyRelations, FunctionPlan, FunctionSql, apply_functions};
use provision::{
    DeclaredKind, DeclaredTable, LakeNamespaces, OrgFailure, OrgPlan, PublishFailed, RunLogKind,
    TableOutcome, TablePublisher, apply_org, apply_org_with,
};

use config::OrgDbAdmin;

static NEXT: AtomicU32 = AtomicU32::new(0);
/// The tables `render_meta` creates in `stair_meta`: writer progress, dead letter, binding,
/// Table API request, the five PgLog tables, the three key-index tables, runs and schedule
/// slots, and the saved Lake rows. The apply adds the execution log.
const META_TABLES: i64 = 16;

fn blocked(variable: &str) -> ! {
    panic!("blocked: {variable} is not set; V41 and V42 need the operator Postgres");
}

fn var(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| blocked(name))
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
        install: std::sync::Arc::new(stair_controller::NoInstallHook),
        lead: None,
    }
}

const CREDENTIAL_KEY: &str = "WUVMTE9XIFNVQk1BUklORVlFTExPVyBTVUJNQVJJTkU=";

/// One in-memory catalog and one credential key for the whole test process. The catalog lives
/// on its own runtime, so every test's runtime may end without taking it down.
fn credentials() -> credentials::Credentials {
    static HELD: std::sync::OnceLock<credentials::Credentials> = std::sync::OnceLock::new();
    HELD.get_or_init(new_credentials).clone()
}

/// A catalog of its own, so a test that re-keys cannot touch another test's orgs.
fn new_credentials() -> credentials::Credentials {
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
        credentials::Credentials::new(std::sync::Arc::new(store), std::sync::Arc::new(sealer))
    })
    .join()
    .expect("credential setup")
}

fn setup_config(database: Option<&str>) -> PgConfig {
    let mut config = PgConfig::from_url(&var("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
    if let Some(database) = database {
        config.database = database.to_owned();
    }
    config
}

async fn setup(database: Option<&str>) -> PgSession {
    setup_config(database)
        .connect()
        .await
        .expect("setup session")
}

fn lr(n: u128) -> TableId {
    TableId(Uuid::from_u128(n))
}

fn lake_schema(n: u128) -> FrozenSchema {
    let nz = std::num::NonZeroU32::new(1).expect("one");
    FrozenSchema {
        table_id: lr(n),
        schema_version: SchemaVersion(nz),
        base_schema_version: None,
        max_column_id: ColumnId(1),
        columns: vec![FrozenColumn {
            id: ColumnId(1),
            name: ColumnLabel("id".to_owned()),
            ty: FrozenType::Bigint,
            nullable: false,
            parse_presence: None,
            position: None,
            added_in: SchemaVersion(nz),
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

fn operational(name: &str, n: u128) -> DeclaredTable {
    DeclaredTable {
        name: name.to_owned(),
        table_id: lr(n),
        definition_version: 1,
        kind: DeclaredKind::Operational {
            schema: lake_schema(n),
            relation: names::storage::operational_relation(lr(n)),
            synced: None,
        },
        indexes: Vec::new(),
        dataset: stair_org::names::Dataset::default_dataset(),
        old_spelling: false,
    }
}

fn lake(name: &str, n: u128) -> DeclaredTable {
    DeclaredTable {
        name: name.to_owned(),
        table_id: lr(n),
        definition_version: 1,
        kind: DeclaredKind::Lake {
            stream: TopicName::new(format!("stair.test.lake.{n}")),
            schema: lake_schema(n),
            partitions: NonZeroU16::new(6).expect("six"),
            max_message_bytes: 589_824,
            log: stair_bridge::LakeLogKind::Kafka,
            partition: None,
        },
        indexes: Vec::new(),
        dataset: stair_org::names::Dataset::default_dataset(),
        old_spelling: false,
    }
}

#[derive(Default)]
struct Recorder {
    seen: Vec<(String, String)>,
    fail_on: Option<usize>,
    run_log: Option<RunLogKind>,
}

impl TablePublisher for Recorder {
    async fn table_done(
        &mut self,
        table: &DeclaredTable,
        outcome: &TableOutcome,
    ) -> Result<(), PublishFailed> {
        let label = match outcome {
            TableOutcome::Ready(_) | TableOutcome::OperationalReady { .. } => "ready".to_owned(),
            TableOutcome::Deferred { condition } => format!("deferred: {condition}"),
            TableOutcome::NotReached => "not reached".to_owned(),
        };
        self.seen.push((table.name.clone(), label));
        if Some(self.seen.len() - 1) == self.fail_on {
            return Err(PublishFailed);
        }
        Ok(())
    }

    async fn run_log_done(&mut self, kind: RunLogKind) {
        self.run_log = Some(kind);
    }
}

/// One org. The controller creates its login roles on the first apply (P12.44 D3).
struct Org {
    id: OrgId,
    database: String,
    roles: provision_names::Roles,
}

mod provision_names {
    pub(crate) type Roles = stair_bridge::provision::OrgRoles;
}

impl Org {
    async fn create(label: &str) -> Self {
        let n = NEXT.fetch_add(1, Ordering::SeqCst);
        let id = OrgId::new(format!("rw1-{}-{label}-{n}", std::process::id()));
        let owner = var("STAIR_ORG_PG_USER");
        let roles = names::storage::org_roles(&id, &owner);
        let database = names::storage::org_database(&id);
        let mut su = setup(None).await;
        for role in [&roles.writer, &roles.table_api] {
            su.execute(&format!("DROP ROLE IF EXISTS {role}"))
                .await
                .expect("drop stale role");
        }
        su.close().await;
        Self {
            id,
            database,
            roles,
        }
    }

    fn plan(&self, tables: Vec<DeclaredTable>) -> OrgPlan {
        OrgPlan {
            org: self.id.clone(),
            tables,
            cdc: None,
            egress: false,
            outputs: Vec::new(),
            first_admin: None,
            output_grant: None,
        }
    }

    async fn apply(&self, tables: Vec<DeclaredTable>) -> (Result<(), OrgFailure>, Recorder) {
        apply_with(&self.plan(tables), &admin(), far()).await
    }

    /// [`Self::apply`] with [`LakeGranted`], for a test that expects a Lake table `ready`.
    async fn apply_granted(
        &self,
        tables: Vec<DeclaredTable>,
    ) -> (Result<(), OrgFailure>, Recorder) {
        let mut recorder = Recorder::default();
        let out = apply_org_with(
            &self.plan(tables),
            &admin(),
            &MemLog::new(6),
            &LakeGranted,
            false,
            far(),
            &mut recorder,
        )
        .await;
        (out, recorder)
    }

    async fn scalar(&self, database: Option<&str>, sql: &str) -> i64 {
        let mut su = setup(database).await;
        let out = su.query_i64(sql).await.expect(sql);
        su.close().await;
        out
    }

    async fn org_scalar(&self, sql: &str) -> i64 {
        let database = self.database.clone();
        self.scalar(Some(&database), sql).await
    }

    async fn run(&self, database: Option<&str>, sql: &str) {
        let mut su = setup(database).await;
        for statement in sql.split(';') {
            su.execute(statement).await.expect(statement);
        }
        su.close().await;
    }

    async fn run_in_org(&self, sql: &str) {
        let database = self.database.clone();
        self.run(Some(&database), sql).await;
    }

    async fn cleanup(&self) {
        self.drop_own().await;
        let mut su = setup(None).await;
        su.execute("DROP ROLE IF EXISTS stair_table_reader")
            .await
            .ok();
        su.close().await;
    }

    /// The org's database and roles. The `lock_wait` tests run side by side, so they stop
    /// here: dropping the shared reader group would fail another test's audit.
    async fn drop_own(&self) {
        let mut su = setup(None).await;
        su.execute(&format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            self.database
        ))
        .await
        .expect("drop database");
        for role in [&self.roles.writer, &self.roles.table_api] {
            su.execute(&format!("DROP ROLE IF EXISTS {role}"))
                .await
                .expect("drop role");
        }
        su.close().await;
    }
}

fn far() -> Instant {
    Instant::now() + Duration::from_secs(120)
}

async fn apply_with(
    plan: &OrgPlan,
    pg: &OrgDbAdmin,
    until: Instant,
) -> (Result<(), OrgFailure>, Recorder) {
    let mut recorder = Recorder::default();
    let out = apply_org(plan, pg, &MemLog::new(6), false, until, &mut recorder).await;
    (out, recorder)
}

/// A Lakekeeper that grants, so V41 and V42 need Postgres only. A real one needs its operator
/// to accept its terms.
struct LakeGranted;

#[async_trait::async_trait]
impl LakeNamespaces for LakeGranted {
    async fn ensure(&self, _org: &OrgId) -> Result<(), &'static str> {
        Ok(())
    }
}

fn permanent(out: &Result<(), OrgFailure>) -> (&str, &'static str) {
    match out {
        Err(OrgFailure::Permanent { object, reason }) => (object.as_str(), reason),
        other => panic!("expected Permanent, got {other:?}"),
    }
}

async fn identity(org: &Org) -> i64 {
    let db = org
        .scalar(
            None,
            &format!(
                "SELECT oid::bigint FROM pg_database WHERE datname = '{}'",
                org.database
            ),
        )
        .await;
    let objects = org
        .org_scalar(
            "SELECT ((SELECT coalesce(sum(oid::bigint), 0) FROM pg_namespace \
               WHERE nspname IN ('stair_lake', 'stair_meta')) \
             + (SELECT coalesce(sum(c.oid::bigint), 0) FROM pg_class c \
               JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'stair_meta') \
             + (SELECT coalesce(sum(oid::bigint), 0) FROM pg_roles WHERE rolname LIKE 'stair_%'))::bigint",
        )
        .await;
    db.wrapping_mul(1_000_000_007).wrapping_add(objects)
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v41_fresh_apply_passes_its_audits_and_a_rerun_creates_nothing() {
    let org = Org::create("fresh").await;

    let (none, recorder) = org.apply(Vec::new()).await;
    assert!(none.is_ok(), "{none:?}");
    assert!(recorder.seen.is_empty());
    let (first, recorder) = org.apply_granted(vec![lake("orders", 1)]).await;
    assert!(first.is_ok(), "{first:?}");
    assert_eq!(recorder.run_log, Some(RunLogKind::Operational));
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'stair_meta' AND c.relkind = 'r'"
        )
        .await,
        META_TABLES
    );
    let before = identity(&org).await;
    let (second, recorder) = org.apply_granted(vec![lake("orders", 1)]).await;
    assert!(second.is_ok(), "{second:?}");
    assert_eq!(recorder.seen, [("orders".to_owned(), "ready".to_owned())]);
    assert_eq!(identity(&org).await, before, "a re-run created an object");

    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v41_two_orgs_applied_at_once_both_succeed() {
    let first = Org::create("par-a").await;
    let second = Org::create("par-b").await;
    let pg = admin();
    let (plan_a, plan_b) = (
        first.plan(vec![lake("a", 1)]),
        second.plan(vec![lake("b", 2)]),
    );

    let (a, b) = tokio::join!(
        apply_with(&plan_a, &pg, far()),
        apply_with(&plan_b, &pg, far())
    );

    assert!(a.0.is_ok(), "{:?}", a.0);
    assert!(b.0.is_ok(), "{:?}", b.0);
    first.cleanup().await;
    second.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v41_an_unmarked_or_foreign_database_is_refused_never_adopted() {
    let org = Org::create("marker").await;
    let owner = var("STAIR_ORG_PG_USER");
    org.run(
        None,
        &format!("CREATE DATABASE {} OWNER {owner}", org.database),
    )
    .await;

    let (unmarked, recorder) = org.apply(vec![lake("t", 1)]).await;
    assert_eq!(
        permanent(&unmarked),
        (org.database.as_str(), "org database unmarked")
    );
    assert!(recorder.seen.is_empty());

    org.run(
        None,
        &format!(
            "COMMENT ON DATABASE {} IS 'stair-org:someone-else'",
            org.database
        ),
    )
    .await;
    let (foreign, _) = org.apply(vec![lake("t", 1)]).await;
    assert_eq!(
        permanent(&foreign),
        (org.database.as_str(), "org database not ours")
    );

    org.run(
        None,
        &format!(
            "COMMENT ON DATABASE {} IS '{}'",
            org.database,
            names::storage::org_marker(&org.id)
        ),
    )
    .await;
    org.run(
        None,
        &format!("ALTER DATABASE {} OWNER TO postgres", org.database),
    )
    .await;
    let (wrong_owner, _) = org.apply(vec![lake("t", 1)]).await;
    assert_eq!(
        permanent(&wrong_owner),
        (org.database.as_str(), "org database not ours")
    );
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v41_a_connection_lost_in_step_one_is_transient_and_runs_no_table_step() {
    let org = Org::create("drop").await;
    let mut holder = setup(None).await;
    holder
        .execute("SELECT pg_advisory_lock(hashtext('stair_provision'))")
        .await
        .expect("hold the provision lock");
    let plan = org.plan(vec![lake("t", 1)]);
    let pg = admin();

    let killer = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let killed = holder
            .query_i64(
                "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                 WHERE query LIKE 'SELECT pg_advisory_lock(%' AND pid <> pg_backend_pid()",
            )
            .await
            .expect("terminate the apply's backend");
        assert_eq!(killed, 1);
    };
    let ((out, recorder), ()) = tokio::join!(apply_with(&plan, &pg, far()), killer);

    match out {
        Err(OrgFailure::Transient(err)) => assert_eq!(err.retry_hint(), RetryHint::Retryable),
        other => panic!("expected Transient, got {other:?}"),
    }
    assert!(recorder.seen.is_empty());
    holder.close().await;
    org.cleanup().await;
}

struct Drift {
    name: &'static str,
    database: Option<String>,
    inject: String,
    undo: String,
    object: &'static str,
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v41_each_audit_difference_fails_permanent_naming_the_object() {
    let org = Org::create("audit").await;
    let (fresh, _) = org.apply(vec![lake("t", 1)]).await;
    assert!(fresh.is_ok(), "{fresh:?}");
    let (db, api) = (org.database.as_str(), org.roles.table_api.as_str());
    let owner = var("STAIR_ORG_PG_USER");
    // The owner's writer membership is judged by step 2 before the audit runs: see
    // `live_roles_an_inheriting_owner_is_refused_and_a_lost_set_is_granted_again`.
    let drifts = [
        Drift {
            name: "PUBLIC CONNECT",
            database: None,
            inject: format!("GRANT CONNECT ON DATABASE {db} TO PUBLIC"),
            undo: format!("REVOKE CONNECT ON DATABASE {db} FROM PUBLIC"),
            object: "database grant to PUBLIC",
        },
        Drift {
            name: "extra grantee",
            database: None,
            inject: format!("CREATE ROLE stray_rw1; GRANT CONNECT ON DATABASE {db} TO stray_rw1"),
            undo: format!("REVOKE CONNECT ON DATABASE {db} FROM stray_rw1; DROP ROLE stray_rw1"),
            object: "database grantee stray_rw1",
        },
        Drift {
            name: "reader group with LOGIN",
            database: None,
            inject: "ALTER ROLE stair_table_reader LOGIN".to_owned(),
            undo: "ALTER ROLE stair_table_reader NOLOGIN".to_owned(),
            object: "role stair_table_reader",
        },
        Drift {
            name: "writer schema owner",
            database: Some(db.to_owned()),
            inject: "ALTER SCHEMA stair_lake OWNER TO postgres".to_owned(),
            undo: format!("ALTER SCHEMA stair_lake OWNER TO {owner}"),
            object: "schema stair_lake",
        },
        Drift {
            name: "writer schema extra grant",
            database: Some(db.to_owned()),
            inject: format!("GRANT CREATE ON SCHEMA stair_lake TO {api}"),
            undo: format!("REVOKE CREATE ON SCHEMA stair_lake FROM {api}"),
            object: "schema stair_lake privileges of",
        },
        Drift {
            name: "stair_meta grant to PUBLIC",
            database: Some(db.to_owned()),
            inject: "GRANT USAGE ON SCHEMA stair_meta TO PUBLIC".to_owned(),
            undo: "REVOKE USAGE ON SCHEMA stair_meta FROM PUBLIC".to_owned(),
            object: "schema stair_meta grant to PUBLIC",
        },
        Drift {
            name: "stair_meta column drift",
            database: Some(db.to_owned()),
            inject: "ALTER TABLE stair_meta.writer_progress ADD COLUMN extra int".to_owned(),
            undo: "ALTER TABLE stair_meta.writer_progress DROP COLUMN extra".to_owned(),
            object: "table writer_progress columns",
        },
        Drift {
            name: "table_api_request with another key",
            database: Some(db.to_owned()),
            inject: "ALTER TABLE stair_meta.table_api_request \
                     DROP CONSTRAINT table_api_request_pkey, ADD PRIMARY KEY (request_key)"
                .to_owned(),
            undo: "ALTER TABLE stair_meta.table_api_request \
                   DROP CONSTRAINT table_api_request_pkey, \
                   ADD PRIMARY KEY (principal, acting_for, request_key)"
                .to_owned(),
            object: "table table_api_request primary key",
        },
        Drift {
            name: "stair_meta table grant to PUBLIC",
            database: Some(db.to_owned()),
            inject: "GRANT SELECT ON stair_meta.table_binding TO PUBLIC".to_owned(),
            undo: "REVOKE SELECT ON stair_meta.table_binding FROM PUBLIC".to_owned(),
            object: "table table_binding grant to PUBLIC",
        },
    ];

    for drift in &drifts {
        org.run(drift.database.as_deref(), &drift.inject).await;
        let (out, recorder) = org.apply(vec![lake("t", 1)]).await;
        let (object, reason) = permanent(&out);
        assert!(object.contains(drift.object), "{}: {object}", drift.name);
        assert_eq!(reason, "audit difference", "{}", drift.name);
        assert!(recorder.seen.is_empty(), "{}", drift.name);
        org.run(drift.database.as_deref(), &drift.undo).await;
        let (healed, _) = org.apply(vec![lake("t", 1)]).await;
        assert!(healed.is_ok(), "{}: {healed:?}", drift.name);
    }
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v42_an_operational_table_and_a_lake_table_are_both_ready() {
    let org = Org::create("tables").await;

    let (out, recorder) = org
        .apply_granted(vec![operational("ops", 1), lake("events", 2)])
        .await;

    assert!(out.is_ok(), "{out:?}");
    assert_eq!(
        recorder.seen,
        [
            ("ops".to_owned(), "ready".to_owned()),
            ("events".to_owned(), "ready".to_owned()),
        ]
    );
    // A Lake table lives in Iceberg (P12.37): only the Operational table has a relation.
    for (n, want) in [(1_u128, 1), (2, 0)] {
        assert_eq!(
            org.org_scalar(&format!(
                "SELECT count(*) FROM pg_class WHERE relname = 't_{n:032x}'"
            ))
            .await,
            want,
            "relation of table {n}"
        );
    }
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v42_a_failing_table_done_ends_the_call_with_publish_and_reports_no_later_table() {
    let org = Org::create("publish").await;
    let plan = org.plan(vec![operational("a", 1), lake("b", 2), lake("c", 3)]);
    let mut recorder = Recorder {
        fail_on: Some(1),
        ..Recorder::default()
    };

    let out = apply_org(
        &plan,
        &admin(),
        &MemLog::new(6),
        false,
        far(),
        &mut recorder,
    )
    .await;

    assert!(matches!(out, Err(OrgFailure::Publish)), "{out:?}");
    assert_eq!(recorder.seen.len(), 2);
    assert_eq!(recorder.seen[1].0, "b");
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn v42_a_deadline_passing_in_step_three_lets_it_finish_then_starts_no_table_step() {
    let org = Org::create("deadline").await;
    let (first, _) = org.apply(vec![lake("t", 1)]).await;
    assert!(first.is_ok(), "{first:?}");
    // Advisory locks are per database: hold it in the org's, where step 3 takes it.
    let mut holder = setup(Some(&org.database)).await;
    holder
        .execute("SELECT pg_advisory_lock(hashtext('stair_meta'))")
        .await
        .expect("hold the meta lock");
    let plan = org.plan(vec![operational("ops", 2), lake("events", 3)]);
    let pg = admin();
    let until = Instant::now() + Duration::from_millis(1500);

    let release = async {
        tokio::time::sleep(Duration::from_millis(3000)).await;
        holder
            .execute("SELECT pg_advisory_unlock(hashtext('stair_meta'))")
            .await
            .expect("release the meta lock");
    };
    let ((out, recorder), ()) = tokio::join!(apply_with(&plan, &pg, until), release);

    assert!(matches!(out, Err(OrgFailure::Deadline)), "{out:?}");
    assert!(recorder.seen.is_empty(), "no table step ran");
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = 'stair_meta' AND c.relkind = 'r'"
        )
        .await,
        META_TABLES,
        "step 3 finished"
    );
    holder.close().await;
    org.cleanup().await;
}

fn ops_relation(n: u128) -> String {
    format!("public.t_{n:032x}")
}

impl Org {
    async fn can(&self, role: &str, n: u128, privilege: &str) -> bool {
        self.org_scalar(&format!(
            "SELECT (CASE WHEN has_table_privilege('{role}', '{}', '{privilege}') \
             THEN 1 ELSE 0 END)::bigint",
            ops_relation(n)
        ))
        .await
            == 1
    }

    async fn oid_of(&self, n: u128) -> i64 {
        self.org_scalar(&format!(
            "SELECT '{}'::regclass::oid::bigint",
            ops_relation(n)
        ))
        .await
    }
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn log_drain_the_writer_role_may_insert_the_file_row_of_a_segment() {
    let org = Org::create("drain").await;
    let writer = org.roles.writer.clone();

    let (out, _) = org.apply(vec![operational("ops", 1)]).await;

    assert!(out.is_ok(), "{out:?}");
    for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
        let sql = format!(
            "SELECT (CASE WHEN has_table_privilege('{writer}', 'stair_meta.log_file', \
             '{privilege}') THEN 1 ELSE 0 END)::bigint"
        );
        assert_eq!(
            org.org_scalar(&sql).await,
            1,
            "writer {privilege} on log_file"
        );
    }
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn op_s1_step_5_creates_the_relation_and_binding_audits_exactly_and_a_rerun_creates_nothing()
{
    let org = Org::create("op5").await;
    let api = org.roles.table_api.clone();
    let writer = org.roles.writer.clone();

    let (first, recorder) = org.apply(vec![operational("ops", 1)]).await;

    assert!(first.is_ok(), "{first:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    for privilege in ["SELECT", "INSERT", "UPDATE", "DELETE"] {
        assert!(org.can(&api, 1, privilege).await, "api {privilege}");
        assert!(!org.can(&writer, 1, privilege).await, "writer {privilege}");
    }
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_class c, aclexplode(c.relacl) a \
             WHERE c.oid = '{}'::regclass AND a.grantee = 0",
            ops_relation(1)
        ))
        .await,
        0,
        "PUBLIC holds nothing"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM stair_meta.table_binding WHERE relation = '{}' \
             AND stream IS NULL AND retired_at IS NULL AND definition_version = 1",
            ops_relation(1)
        ))
        .await,
        1
    );
    let oid = org.oid_of(1).await;
    let (second, recorder) = org.apply(vec![operational("ops", 1)]).await;
    assert!(second.is_ok(), "{second:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    assert_eq!(org.oid_of(1).await, oid, "a re-run recreated the relation");
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn op_s1_a_drifted_grant_defers_the_table_and_is_never_repaired() {
    let org = Org::create("opdrift").await;
    let writer = org.roles.writer.clone();
    let (first, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(first.is_ok(), "{first:?}");
    org.run_in_org(&format!("GRANT SELECT ON {} TO {writer}", ops_relation(1)))
        .await;

    let (again, recorder) = org.apply(vec![operational("ops", 1)]).await;

    assert!(again.is_ok(), "{again:?}");
    assert_eq!(
        recorder.seen,
        [("ops".to_owned(), "deferred: relation audit".to_owned())]
    );
    assert!(
        org.can(&writer, 1, "SELECT").await,
        "the drift was repaired"
    );
    org.run_in_org(&format!(
        "REVOKE SELECT ON {} FROM {writer}",
        ops_relation(1)
    ))
    .await;
    let (healed, recorder) = org.apply(vec![operational("ops", 1)]).await;
    assert!(healed.is_ok(), "{healed:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn op_s1_the_cut_keeps_select_revokes_row_dml_and_refuses_a_relisted_table() {
    let org = Org::create("opcut").await;
    let api = org.roles.table_api.clone();
    let pg = admin();
    let (first, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(first.is_ok(), "{first:?}");

    let cut = provision::steps::retire_binding(&pg, &org.id, lr(1)).await;
    let again = provision::steps::retire_binding(&pg, &org.id, lr(1)).await;

    assert!(cut.is_ok(), "{cut:?}");
    assert!(again.is_ok(), "a second cut is a no-op: {again:?}");
    assert!(org.can(&api, 1, "SELECT").await);
    for privilege in ["INSERT", "UPDATE", "DELETE"] {
        assert!(!org.can(&api, 1, privilege).await, "{privilege} survived");
    }
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM stair_meta.table_binding WHERE retired_at IS NOT NULL"
        )
        .await,
        1
    );
    let (relisted, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(
        matches!(relisted, Err(OrgFailure::Cut(table)) if table == lr(1)),
        "{relisted:?}"
    );
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn op_s1_the_cut_of_a_never_provisioned_table_writes_nothing() {
    let org = Org::create("opnever").await;
    let (first, _) = org.apply(vec![lake("events", 2)]).await;
    assert!(first.is_ok(), "{first:?}");

    let cut = provision::steps::retire_binding(&admin(), &org.id, lr(9)).await;

    assert!(cut.is_ok(), "{cut:?}");
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM stair_meta.table_binding WHERE retired_at IS NOT NULL"
        )
        .await,
        0
    );
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn op_s1_a_type_the_api_cannot_bind_is_deferred() {
    let org = Org::create("opcols").await;
    let keyed = operational("keyed", 1);
    let mut text = operational("text", 2);
    // `jsonb` has no logical type: the column list cannot be built, so the table is deferred.
    if let DeclaredKind::Operational { schema, .. } = &mut text.kind {
        schema.columns[0].ty = FrozenType::Jsonb;
    }

    let (out, recorder) = org.apply(vec![keyed, text]).await;

    assert!(out.is_ok(), "{out:?}");
    assert_eq!(
        recorder.seen,
        [
            ("keyed".to_owned(), "ready".to_owned()),
            ("text".to_owned(), "deferred: relation columns".to_owned()),
        ]
    );
    // The ready table's row and the execution log's.
    assert_eq!(
        org.org_scalar("SELECT count(*) FROM stair_meta.table_binding")
            .await,
        2
    );
    org.cleanup().await;
}

/// A `count(*)` function over the Operational relation of table `n`.
fn count_function(org: &Org, n: u128, returns: stair_bridge::provision::ReturnsDdl) -> FunctionSql {
    use stair_bridge::provision::{FunctionDdlSpec, Volatility};
    FunctionSql {
        name: "row_count".to_owned(),
        spec: FunctionDdlSpec {
            name: stair_bridge::ObjectName::new("row_count"),
            params: Vec::new(),
            returns,
            volatility: Volatility::Stable,
            body: format!("SELECT count(*) FROM public.\"t_{n:032x}\""),
            table_api_role: org.roles.table_api.clone(),
        },
        reads: Vec::new(),
        writes: Vec::new(),
        relations: BodyRelations::default(),
    }
}

async fn run_functions(org: &Org, functions: Vec<FunctionSql>) -> Result<(), OrgFailure> {
    let plan = FunctionPlan {
        org: org.id.clone(),
        functions,
    };
    apply_functions(&plan, &admin(), far()).await
}

/// P12.32 D-SF4 and UV-4: the step creates and grants, a refused body changes nothing,
/// and an edit that changes a return type or removes the function goes through.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn fn_s1_the_step_creates_grants_rolls_back_and_replaces() {
    use stair_bridge::provision::ReturnsDdl;
    let org = Org::create("fn1").await;
    let api = org.roles.table_api.clone();
    let (applied, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(applied.is_ok(), "{applied:?}");
    let functions = |sql: &str| {
        format!(
            "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'stair_fn' AND {sql}"
        )
    };

    let created = run_functions(
        &org,
        vec![count_function(
            &org,
            1,
            ReturnsDdl::Scalar(LogicalType::BigInt),
        )],
    )
    .await;

    assert!(created.is_ok(), "{created:?}");
    assert_eq!(org.org_scalar(&functions("proname = 'row_count'")).await, 1);
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT (CASE WHEN has_function_privilege('{api}', 'stair_fn.row_count()', 'EXECUTE') \
             AND has_schema_privilege('{api}', 'stair_fn', 'USAGE') THEN 1 ELSE 0 END)::bigint"
        ))
        .await,
        1,
        "the Table API role may call it"
    );
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM pg_proc p, aclexplode(p.proacl) a WHERE p.proname = 'row_count' AND a.grantee = 0"
        )
        .await,
        0,
        "PUBLIC holds no EXECUTE"
    );

    let mut broken = count_function(&org, 1, ReturnsDdl::Scalar(LogicalType::BigInt));
    broken.spec.body = "SELECT count(*) FROM public.t_does_not_exist".to_owned();
    let refused = run_functions(&org, vec![broken]).await;
    let Err(OrgFailure::Function { name, message }) = refused else {
        panic!("expected Function, got {refused:?}");
    };
    assert_eq!(name, "row_count");
    assert!(message.contains("does not exist"), "{message}");
    assert_eq!(
        org.org_scalar(&functions(
            "proname = 'row_count' AND prorettype = 'bigint'::regtype"
        ))
        .await,
        1,
        "the previous function keeps serving"
    );

    let replaced = run_functions(
        &org,
        vec![count_function(
            &org,
            1,
            ReturnsDdl::Scalar(LogicalType::Text),
        )],
    )
    .await;
    assert!(replaced.is_ok(), "{replaced:?}");
    assert_eq!(
        org.org_scalar(&functions("prorettype = 'text'::regtype"))
            .await,
        1
    );

    let emptied = run_functions(&org, Vec::new()).await;
    assert!(emptied.is_ok(), "{emptied:?}");
    assert_eq!(org.org_scalar(&functions("true")).await, 0);
    org.cleanup().await;
}

/// `count_function` as `name`, with the relation that its body names.
fn count_over(org: &Org, name: &str, n: u128) -> FunctionSql {
    use stair_bridge::provision::{PgRelation, ReturnsDdl};
    let mut function = count_function(org, n, ReturnsDdl::Scalar(LogicalType::BigInt));
    name.clone_into(&mut function.name);
    function.spec.name = stair_bridge::ObjectName::new(name);
    function.relations.named = vec![PgRelation {
        schema: stair_bridge::PgSchema::new("public").expect("schema"),
        table: stair_bridge::ObjectName::new(format!("t_{n:032x}")),
    }];
    function
}

/// `name`, which returns the rows of table `n` with `setof`.
fn rows_of(org: &Org, name: &str, n: u128) -> FunctionSql {
    let mut function = count_over(org, name, n);
    function.spec.returns =
        stair_bridge::provision::ReturnsDdl::Setof(function.relations.named[0].clone());
    function.spec.body = format!("SELECT * FROM public.\"t_{n:032x}\"");
    function
}

impl Org {
    /// The `oid` of each function, `0` for one that does not exist.
    async fn function_oids<const N: usize>(&self, names: [&str; N]) -> [i64; N] {
        let mut oids = [0; N];
        for (oid, name) in oids.iter_mut().zip(names) {
            *oid = self
                .org_scalar(&format!(
                    "SELECT coalesce(to_regprocedure('stair_fn.{name}()')::oid::bigint, 0)"
                ))
                .await;
        }
        oids
    }
}

// V24: an apply drops and creates a function only when it, or a table of it, changed, or
// the Table API role cannot execute it.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn function_step_replaces_only_the_functions_that_changed() {
    let org = Org::create("fnkeep").await;
    let (applied, _) = org
        .apply(vec![operational("one", 1), operational("two", 2)])
        .await;
    assert!(applied.is_ok(), "{applied:?}");
    let declared = || {
        vec![
            count_over(&org, "a", 1),
            count_over(&org, "b", 2),
            rows_of(&org, "c", 1),
            count_over(&org, "d", 2),
        ]
    };
    let names = ["a", "b", "c", "d"];
    let step = async |functions| {
        let stepped = run_functions(&org, functions).await;
        assert!(stepped.is_ok(), "{stepped:?}");
        org.function_oids(names).await
    };
    let first = step(declared()).await;
    assert!(first.iter().all(|oid| *oid != 0), "{first:?}");
    assert_eq!(step(declared()).await, first, "nothing changed");

    let changed = || {
        let mut functions = declared();
        functions[0].spec.body.push_str(" WHERE true");
        functions
    };
    let [a, b, c, d] = step(changed()).await;
    assert_ne!(a, first[0]);
    assert_eq!([b, c, d], first[1..]);

    org.run_in_org(&format!(
        "ALTER TABLE {} ADD COLUMN note text",
        ops_relation(1)
    ))
    .await;
    let [a2, b2, c2, d2] = step(changed()).await;
    assert!(a2 != a && c2 != c, "they name the table that changed");
    assert_eq!([b2, d2], [b, d]);

    org.run_in_org("COMMENT ON FUNCTION stair_fn.b() IS NULL")
        .await;
    let replaced = step(changed()).await;
    assert_ne!(replaced[1], b2);
    assert_eq!([replaced[0], replaced[2], replaced[3]], [a2, c2, d2]);
    assert_eq!(step(changed()).await, replaced, "replaced once");

    let api = &org.roles.table_api;
    org.run_in_org(&format!(
        "REVOKE EXECUTE ON FUNCTION stair_fn.b() FROM \"{api}\""
    ))
    .await;
    let can_execute =
        format!("SELECT has_function_privilege('{api}', 'stair_fn.b()', 'EXECUTE')::int::bigint");
    assert_eq!(org.org_scalar(&can_execute).await, 0);
    let granted = step(changed()).await;
    assert_eq!(org.org_scalar(&can_execute).await, 1);
    assert_ne!(granted[1], replaced[1]);
    assert_eq!(
        [granted[0], granted[2], granted[3]],
        [replaced[0], replaced[2], replaced[3]]
    );
    let replaced = granted;

    let mut without_d = changed();
    without_d.pop();
    assert_eq!(
        step(without_d).await,
        [replaced[0], replaced[1], replaced[2], 0]
    );
    org.cleanup().await;
}

// ---- Phase 15: the files step and the ready set ----

use provision::files::{
    FilesCheck, FilesReady, FilesRefused, ensure_files_for_existing_orgs, files_step,
};

/// An org with an applied Operational table, so its database and roles exist.
async fn provisioned(label: &str) -> Org {
    let org = Org::create(label).await;
    let (out, _) = org.apply(vec![operational("t", 1)]).await;
    out.expect("apply");
    org
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn files_step_creates_audits_repeats_with_no_write_and_refuses_drift() {
    let org = provisioned("files").await;
    let pg = admin();

    files_step(&org.id, &pg, far())
        .await
        .expect("first pass creates");
    let oid = org
        .org_scalar("SELECT 'stair_files.files'::regclass::oid::bigint")
        .await;
    assert_eq!(
        org.org_scalar("SELECT count(*) FROM pg_namespace WHERE nspname = 'stair_files'")
            .await,
        1
    );

    // The second pass finds the schema and only audits: the relation is the same one.
    files_step(&org.id, &pg, far())
        .await
        .expect("second pass audits");
    assert_eq!(
        org.org_scalar("SELECT 'stair_files.files'::regclass::oid::bigint")
            .await,
        oid
    );

    // Drift is refused, never repaired.
    let api = &org.roles.table_api;
    org.run_in_org(&format!("GRANT DELETE ON stair_files.files TO {api}"))
        .await;
    let refused = files_step(&org.id, &pg, far()).await.expect_err("drift");
    assert!(
        matches!(&refused, FilesRefused::Refused(d) if d.contains("privileges")),
        "{refused:?}"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM information_schema.role_table_grants \
             WHERE table_schema = 'stair_files' AND table_name = 'files' \
               AND grantee = '{api}' AND privilege_type = 'DELETE'"
        ))
        .await,
        1,
        "the audit does not repair"
    );
    org.run_in_org(&format!("REVOKE DELETE ON stair_files.files FROM {api}"))
        .await;
    files_step(&org.id, &pg, far())
        .await
        .expect("repaired by the operator");

    // A passed deadline is a skip, not a refusal.
    let skipped = files_step(&org.id, &pg, Instant::now() - Duration::from_secs(1))
        .await
        .expect_err("deadline");
    assert!(matches!(skipped, FilesRefused::Skipped(_)), "{skipped:?}");
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn the_boot_task_marks_every_reachable_org_and_skips_an_unreachable_one() {
    let (first, second) = (provisioned("boot-a").await, provisioned("boot-b").await);
    let ghost = OrgId::new(format!("rw1-{}-ghost", std::process::id()));
    let ready = std::sync::Arc::new(FilesReady::default());

    ensure_files_for_existing_orgs(
        admin(),
        vec![first.id.clone(), ghost.clone(), second.id.clone()],
        std::sync::Arc::clone(&ready),
        Duration::from_secs(30),
    )
    .await;

    assert_eq!(ready.check(&first.id), FilesCheck::Ready);
    assert_eq!(ready.check(&second.id), FilesCheck::Ready);
    assert_eq!(
        ready.check(&ghost),
        FilesCheck::Unchecked,
        "an org with no database got no answer"
    );
    for org in [&first, &second] {
        assert_eq!(
            org.org_scalar("SELECT count(*) FROM pg_namespace WHERE nspname = 'stair_files'")
                .await,
            1
        );
        org.cleanup().await;
    }
}

/// The stored password of `role`, opened with the live test's key.
async fn stored_password(role: &str) -> String {
    password_in(&credentials(), role).await
}

async fn password_in(creds: &credentials::Credentials, role: &str) -> String {
    let row = creds
        .store
        .role(role)
        .await
        .expect("store")
        .expect("row present");
    creds
        .sealer
        .open(&row.key_id, &credentials::role_context(role), &row.sealed)
        .expect("opens")
        .into_inner()
}

async fn login_as(org: &Org, role: &str) -> Result<PgSession, stair_bridge::WriteError> {
    login_with(org, role, stored_password(role).await).await
}

async fn login_with(
    org: &Org,
    role: &str,
    password: String,
) -> Result<PgSession, stair_bridge::WriteError> {
    let pg = admin();
    let mut config = PgConfig::new(
        pg.host.as_str(),
        pg.port,
        role,
        stair_bridge::Secret::new(password),
        org.database.as_str(),
    );
    config.ssl_mode = pg.ssl_mode;
    config.connect().await
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_roles_apply_creates_each_role_and_the_stored_password_logs_in() {
    let org = Org::create("roles-create").await;

    let (first, _) = org.apply(vec![lake("orders", 1)]).await;
    assert!(first.is_ok(), "{first:?}");
    let before = credentials()
        .store
        .role(&org.roles.writer)
        .await
        .expect("store");
    let (second, _) = org.apply(vec![lake("orders", 1)]).await;

    assert!(second.is_ok(), "{second:?}");
    assert_eq!(
        credentials()
            .store
            .role(&org.roles.writer)
            .await
            .expect("store"),
        before,
        "a re-run keeps the stored verifier"
    );
    for role in [&org.roles.writer, &org.roles.table_api] {
        let session = login_as(&org, role)
            .await
            .expect("the stored password logs in");
        session.close().await;
    }
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_roles_a_row_without_its_role_creates_the_role() {
    let org = Org::create("roles-missing").await;
    let (first, _) = org.apply(vec![lake("orders", 1)]).await;
    assert!(first.is_ok(), "{first:?}");
    let owner = var("STAIR_ORG_PG_USER");

    for role in [&org.roles.writer, &org.roles.table_api] {
        // Its grants in the org database go first: `DROP ROLE` is refused while they stand.
        org.run_in_org(&format!("DROP OWNED BY {role}")).await;
        // CASCADE takes the owner's own grant of the role, which hangs from its ADMIN one.
        org.run(
            None,
            &format!("REVOKE {role} FROM {owner} CASCADE; DROP OWNED BY {role}; DROP ROLE {role}"),
        )
        .await;

        let (again, _) = org.apply(vec![lake("orders", 1)]).await;

        assert!(again.is_ok(), "{role}: {again:?}");
        let session = login_as(&org, role).await.expect("recreated role logs in");
        session.close().await;
    }
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_roles_a_role_the_owner_cannot_administer_is_refused_by_name() {
    let org = Org::create("roles-foreign").await;
    org.run(
        None,
        &format!("CREATE ROLE {} LOGIN PASSWORD 'x'", org.roles.writer),
    )
    .await;

    let (refused, recorder) = org.apply(vec![lake("t", 1)]).await;

    assert_eq!(
        permanent(&refused),
        (
            org.roles.writer.as_str(),
            "login role not administered by the owning role"
        )
    );
    assert!(recorder.seen.is_empty());
    org.cleanup().await;
}

/// The options `owner` holds on `role` over all its rows: 4 for `ADMIN`, 2 for `INHERIT`, 1 for
/// `SET`.
fn membership_options(role: &str, owner: &str) -> String {
    format!(
        "SELECT (coalesce(bool_or(admin_option), false)::int * 4 \
         + coalesce(bool_or(inherit_option), false)::int * 2 \
         + coalesce(bool_or(set_option), false)::int)::bigint \
         FROM pg_catalog.pg_auth_members \
         WHERE roleid = '{role}'::regrole AND member = '{owner}'::regrole"
    )
}

/// Design OM1: the owner's membership in the writer is judged over all its rows. `INHERIT` on any
/// row stops the apply by role name and is never repaired; a membership left with no `SET` gets
/// `SET` again (OM2).
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_roles_an_inheriting_owner_is_refused_and_a_lost_set_is_granted_again() {
    let org = Org::create("roles-membership").await;
    let (fresh, _) = org.apply(vec![lake("t", 1)]).await;
    assert!(fresh.is_ok(), "{fresh:?}");
    let (writer, owner) = (org.roles.writer.clone(), var("STAIR_ORG_PG_USER"));
    let options = membership_options(&writer, &owner);

    org.run(
        None,
        &format!("GRANT {writer} TO {owner} WITH INHERIT TRUE"),
    )
    .await;
    let (refused, recorder) = org.apply(vec![lake("t", 1)]).await;
    assert_eq!(
        permanent(&refused),
        (writer.as_str(), "login role inherited by the owning role")
    );
    assert!(recorder.seen.is_empty());
    assert_eq!(org.scalar(None, &options).await & 2, 2, "never repaired");
    org.run(
        None,
        &format!("GRANT {writer} TO {owner} WITH INHERIT FALSE"),
    )
    .await;

    // A superuser owner's grant is recorded as the bootstrap superuser's; a plain `CREATEROLE`
    // owner's as its own. Revoking both leaves `SET` on no row.
    org.run(
        None,
        &format!(
            "REVOKE SET OPTION FOR {writer} FROM {owner} GRANTED BY {owner}; \
             REVOKE SET OPTION FOR {writer} FROM {owner}"
        ),
    )
    .await;
    assert_eq!(org.scalar(None, &options).await & 1, 0, "SET revoked");
    let (healed, _) = org.apply(vec![lake("t", 1)]).await;
    assert!(healed.is_ok(), "{healed:?}");
    assert_eq!(org.scalar(None, &options).await & 3, 1, "SET only, again");
    org.cleanup().await;
}

/// Design OM6: a plain `CREATEROLE` owner, not a superuser. Postgres gives it `ADMIN` on each
/// role it creates, so the first reconcile grants the writer `SET` only, and the second alters
/// both roles with no `ADMIN` grant of its own.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_roles_a_plain_createrole_owner_creates_then_alters_its_roles() {
    use stair_catalog::RoleKind;
    let owner = format!("rw1_plain_owner_{}", std::process::id());
    let id = OrgId::new(format!("rw1-{}-plain-owner", std::process::id()));
    let roles = names::storage::org_roles(&id, &owner);
    let mut su = setup(None).await;
    for role in [&roles.writer, &roles.table_api, &owner] {
        su.execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await
            .expect("drop stale role");
    }
    su.execute(&format!(
        "CREATE ROLE {owner} LOGIN CREATEROLE PASSWORD 'plain-owner-password'"
    ))
    .await
    .expect("plain owner");
    let pg = admin();
    let mut config = PgConfig::new(
        pg.host.as_str(),
        pg.port,
        owner.as_str(),
        stair_bridge::Secret::new("plain-owner-password".to_owned()),
        setup_config(None).database.as_str(),
    );
    config.ssl_mode = pg.ssl_mode;
    let mut session = config.connect().await.expect("plain owner session");
    let own = new_credentials();

    for pass in ["create", "alter"] {
        let done = provision::roles::reconcile_roles(
            &mut session,
            &own,
            &id,
            &owner,
            &[RoleKind::Writer, RoleKind::TableApi],
            stair_controller::config::PasswordMode::Verifier,
        )
        .await;
        assert!(done.is_ok(), "{pass}: {done:?}");
    }
    session.close().await;

    let writer = su
        .query_i64(&membership_options(&roles.writer, &owner))
        .await
        .expect("writer options");
    let table_api = su
        .query_i64(&membership_options(&roles.table_api, &owner))
        .await
        .expect("table api options");
    assert_eq!(
        (writer, table_api),
        (5, 4),
        "ADMIN and SET, then ADMIN only"
    );
    for role in [&roles.writer, &roles.table_api, &owner] {
        su.execute(&format!("DROP ROLE IF EXISTS {role}"))
            .await
            .expect("drop role");
    }
    su.close().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn live_rekey_the_old_password_is_refused_and_the_new_one_logs_in() {
    let org = Org::create("rekey").await;
    let own = new_credentials();
    let pg = OrgDbAdmin {
        credentials: Some(own.clone()),
        ..admin()
    };
    let (first, _) = apply_with(&org.plan(vec![lake("orders", 1)]), &pg, far()).await;
    assert!(first.is_ok(), "{first:?}");
    let roles = [org.roles.writer.clone(), org.roles.table_api.clone()];
    let mut old = Vec::new();
    for role in &roles {
        old.push(password_in(&own, role).await);
    }
    let token_before = own.store.query_tokens().await.expect("tokens");

    let outcomes = stair_controller::rekey_with(&own, &pg)
        .await
        .expect("rekey");

    assert_eq!(outcomes.len(), 1, "only this org holds rows");
    assert!(outcomes[0].1.is_ok(), "{:?}", outcomes[0].1);
    for (role, old) in roles.iter().zip(old) {
        assert!(
            login_with(&org, role, old).await.is_err(),
            "{role}: the old password still logs in"
        );
        let new = password_in(&own, role).await;
        let session = login_with(&org, role, new)
            .await
            .expect("the new password logs in");
        session.close().await;
    }
    let token_after = own.store.query_tokens().await.expect("tokens");
    assert_eq!(token_after.len(), 1);
    assert_ne!(token_after[0].hash, token_before[0].hash);
    org.cleanup().await;
}

/// The comment on `database`, `None` when it has none or is not there.
async fn comment_on(session: &mut PgSession, database: &str) -> Option<String> {
    let sql = format!(
        "SELECT pg_catalog.shobj_description(oid, 'pg_database') FROM pg_catalog.pg_database \
         WHERE datname = '{database}'"
    );
    let rows = session.query_rows_text(&sql).await.expect(&sql);
    rows.into_iter().flatten().next().flatten()
}

async fn database_exists(session: &mut PgSession, database: &str) -> bool {
    let sql = format!("SELECT datname FROM pg_catalog.pg_database WHERE datname = '{database}'");
    !session.query_rows_text(&sql).await.expect(&sql).is_empty()
}

/// V13 (D11): step 1 is cut after the create, after the mark and after the rename, as the server
/// is left each time. No project is refused, and no database has a final name without its mark.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn p1311_a_cut_database_step_refuses_no_project() {
    let pg = admin();
    let password = stair_bridge::SecretSource::from_env()
        .resolve(&pg.password)
        .expect("password");
    let mut own = PgConfig::new(
        pg.host.as_str(),
        pg.port,
        pg.user.as_str(),
        password,
        "postgres",
    );
    own.ssl_mode = pg.ssl_mode;
    let mut owner = own.connect().await.expect("the owning role");

    let after_create = "CREATE DATABASE stair_new_database";
    let after_mark = "COMMENT ON DATABASE stair_new_database IS 'stair-org:cut-elsewhere'";
    for (label, cut) in [
        ("cut-create", vec![after_create]),
        ("cut-mark", vec![after_create, after_mark]),
    ] {
        for statement in cut {
            owner.execute(statement).await.expect(statement);
        }
        let org = Org::create(label).await;
        org.apply(Vec::new()).await.0.expect(label);
        let marker = format!("stair-org:{}", org.id.as_str());
        assert_eq!(comment_on(&mut owner, &org.database).await, Some(marker));
        assert!(!database_exists(&mut owner, "stair_new_database").await);
        org.cleanup().await;
    }

    let org = Org::create("cut-rename").await;
    let marker = format!("stair-org:{}", org.id.as_str());
    for statement in [
        after_create.to_owned(),
        format!("COMMENT ON DATABASE stair_new_database IS '{marker}'"),
        format!(
            "ALTER DATABASE stair_new_database RENAME TO {}",
            org.database
        ),
    ] {
        owner.execute(&statement).await.expect(&statement);
    }
    org.apply(Vec::new()).await.0.expect("after the rename");
    assert_eq!(comment_on(&mut owner, &org.database).await, Some(marker));
    org.cleanup().await;
    owner.close().await;
}

/// V14 (D11): a database with the temporary name that another role owns is not dropped, even
/// when the owning role could drop it through membership.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn p1311_another_roles_database_with_the_temporary_name_is_kept() {
    let mut su = setup(None).await;
    let other = format!("p1311_other_{}", std::process::id());
    for statement in [
        format!("CREATE ROLE {other} NOLOGIN"),
        format!("GRANT {other} TO {}", var("STAIR_ORG_PG_USER")),
        format!("CREATE DATABASE stair_new_database OWNER {other}"),
    ] {
        su.execute(&statement).await.expect(&statement);
    }

    let org = Org::create("foreign-temp").await;
    let (out, _) = org.apply(Vec::new()).await;

    assert!(out.is_err(), "the step took over another role's database");
    assert!(database_exists(&mut su, "stair_new_database").await);
    assert!(!database_exists(&mut su, &org.database).await);
    for statement in [
        "DROP DATABASE stair_new_database".to_owned(),
        format!("DROP ROLE {other}"),
    ] {
        su.execute(&statement).await.expect(&statement);
    }
    su.close().await;
    org.cleanup().await;
}

/// `table` with one more column, `note`, as a later definition would declare it.
fn with_note(mut table: DeclaredTable) -> DeclaredTable {
    let DeclaredKind::Operational { schema, .. } = &mut table.kind else {
        panic!("an Operational table");
    };
    let mut note = schema.columns[0].clone();
    note.id = ColumnId(2);
    note.name = ColumnLabel("note".to_owned());
    note.ty = FrozenType::Varchar;
    note.nullable = true;
    schema.columns.push(note);
    schema.max_column_id = ColumnId(2);
    table.definition_version += 1;
    table
}

fn busy_table(out: &Result<(), OrgFailure>) -> &str {
    match out {
        Err(OrgFailure::Busy { relation }) => relation,
        other => panic!("expected Busy, got {other:?}"),
    }
}

impl Org {
    /// A session that holds table `n` as a merge does, until it commits.
    async fn merge_on(&self, n: u128) -> PgSession {
        let mut session = setup(Some(&self.database)).await;
        session.begin().await.expect("begin");
        session
            .execute(&format!(
                "LOCK TABLE public.\"t_{n:032x}\" IN EXCLUSIVE MODE"
            ))
            .await
            .expect("hold");
        session
    }

    async fn columns_of(&self, n: u128) -> i64 {
        self.org_scalar(&format!(
            "SELECT count(*) FROM information_schema.columns \
             WHERE table_schema = 'public' AND table_name = 't_{n:032x}'"
        ))
        .await
    }
}

// V25, PD10: step 5 asks for the lock only for a change, and gives up briefly.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_step_5_is_busy_only_for_a_change_of_a_held_table() {
    let org = Org::create("lockstep").await;
    let (applied, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(applied.is_ok(), "{applied:?}");
    let mut merge = org.merge_on(1).await;

    let (same, recorder) = org.apply(vec![operational("ops", 1)]).await;
    assert!(same.is_ok(), "{same:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);

    let started = Instant::now();
    let (held, recorder) = org.apply(vec![with_note(operational("ops", 1))]).await;
    assert_eq!(busy_table(&held), format!("t_{:032x}", 1));
    assert!(recorder.seen.is_empty(), "{:?}", recorder.seen);
    assert!(started.elapsed() < Duration::from_secs(10), "waited");
    assert_eq!(org.columns_of(1).await, 1);

    merge.commit().await.expect("release");
    let (free, recorder) = org.apply(vec![with_note(operational("ops", 1))]).await;
    assert!(free.is_ok(), "{free:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    assert_eq!(org.columns_of(1).await, 2);
    merge.close().await;
    org.drop_own().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_an_apply_with_no_new_index_sends_no_index_statement() {
    let org = Org::create("lockindex").await;
    let index = |predicate: &[(&str, i64)]| stair_bridge::provision::IndexDdl {
        columns: vec!["id".to_owned()],
        predicate: predicate
            .iter()
            .map(|(column, value)| {
                let value = stair_bridge::provision::IndexValue::Integer(*value);
                ((*column).to_owned(), value)
            })
            .collect(),
    };
    let indexed = |indexes: Vec<_>| {
        let mut table = operational("ops", 1);
        table.indexes = indexes;
        vec![table]
    };
    let (first, _) = org.apply(indexed(vec![index(&[])])).await;
    assert!(first.is_ok(), "{first:?}");
    // Every DDL statement that starts in the org database, the skipped ones too.
    let mut su = setup(Some(&org.database)).await;
    for sql in [
        "CREATE SCHEMA probe",
        "CREATE TABLE probe.ddl (query text)",
        "GRANT USAGE ON SCHEMA probe TO PUBLIC",
        "GRANT INSERT ON probe.ddl TO PUBLIC",
        "CREATE FUNCTION probe.note() RETURNS event_trigger LANGUAGE plpgsql AS \
         $$ BEGIN INSERT INTO probe.ddl VALUES (current_query()); END $$",
        "CREATE EVENT TRIGGER probe_ddl ON ddl_command_start EXECUTE FUNCTION probe.note()",
    ] {
        su.execute(sql).await.expect(sql);
    }
    su.close().await;
    let sent = "SELECT count(*) FROM probe.ddl \
                WHERE query LIKE 'CREATE INDEX IF NOT EXISTS \"ix\\_%\" ON \"public\".%'";
    let mut merge = org.merge_on(1).await;

    let (same, recorder) = org.apply(indexed(vec![index(&[])])).await;
    assert!(same.is_ok(), "{same:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    assert_eq!(org.org_scalar(sent).await, 0);
    let both = || indexed(vec![index(&[]), index(&[("id", 7)])]);
    let (held, _) = org.apply(both()).await;
    assert_eq!(busy_table(&held), format!("t_{:032x}", 1));
    merge.commit().await.expect("release");

    let (added, _) = org.apply(both()).await;
    assert!(added.is_ok(), "{added:?}");
    let (again, _) = org.apply(both()).await;
    assert!(again.is_ok(), "{again:?}");
    assert_eq!(org.org_scalar(sent).await, 1);
    merge.close().await;
    org.drop_own().await;
}

/// The relay's half of an apply, with the stream of table 1.
fn cdc_plan(org: &Org) -> provision::CdcPlan {
    use storage_names::{PublicationKind, cdc_publication, relay_role};
    provision::CdcPlan {
        relay: relay_role(&org.id),
        main_publication: cdc_publication(&org.id, PublicationKind::Main),
        insert_publication: cdc_publication(&org.id, PublicationKind::Insert),
        streams: [(
            lr(1),
            stair_log::StreamId::new(format!("cdc.{}", org.database)),
        )]
        .into(),
        max_message_bytes: 1 << 20,
    }
}

// A table that the relay already reads gets no statement: `REPLICA IDENTITY` would lock it.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_a_published_table_is_not_locked_again() {
    let org = Org::create("lockcdc").await;
    let mut plan = org.plan(vec![operational("ops", 1)]);
    plan.cdc = Some(cdc_plan(&org));
    let (first, recorder) = apply_with(&plan, &admin(), far()).await;
    assert!(first.is_ok(), "{first:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    let mut merge = org.merge_on(1).await;

    let (again, recorder) = apply_with(&plan, &admin(), far()).await;

    assert!(again.is_ok(), "{again:?}");
    assert_eq!(recorder.seen, [("ops".to_owned(), "ready".to_owned())]);
    merge.commit().await.expect("release");
    merge.close().await;
    let relay = cdc_plan(&org).relay;
    org.drop_own().await;
    let mut su = setup(None).await;
    su.execute(&format!("DROP ROLE IF EXISTS {relay}"))
        .await
        .expect("drop relay role");
    su.close().await;
}

// V26, PD7: reads of about a second each, one after the other with no gap, do not stop a new
// column, and none of them waits long for it.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_readers_do_not_stop_a_new_column() {
    let org = Org::create("lockread").await;
    let (applied, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(applied.is_ok(), "{applied:?}");
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let readers: Vec<_> = (0..8)
        .map(|reader| {
            let (database, stop) = (org.database.clone(), std::sync::Arc::clone(&stop));
            tokio::spawn(async move {
                let mut session = setup(Some(&database)).await;
                tokio::time::sleep(Duration::from_millis(125 * reader)).await;
                let mut slowest = Duration::ZERO;
                while !stop.load(Ordering::SeqCst) {
                    session.begin().await.expect("begin");
                    let asked = Instant::now();
                    session
                        .query_i64(&format!("SELECT count(*) FROM public.\"t_{:032x}\"", 1))
                        .await
                        .expect("read");
                    slowest = slowest.max(asked.elapsed());
                    session.execute("SELECT pg_sleep(1)").await.expect("hold");
                    session.commit().await.expect("commit");
                }
                session.close().await;
                slowest
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let mut tries = 1;
    while let (Err(held), _) = org.apply(vec![with_note(operational("ops", 1))]).await {
        assert!(matches!(held, OrgFailure::Busy { .. }), "{held:?}");
        assert!(tries < 3, "not added in three tries");
        tries += 1;
    }

    stop.store(true, Ordering::SeqCst);
    for reader in readers {
        let slowest = reader.await.expect("reader");
        assert!(
            slowest < Duration::from_secs(3),
            "a read waited {slowest:?}"
        );
    }
    assert_eq!(org.columns_of(1).await, 2);
    org.drop_own().await;
}

// V25, PD10: the body check takes a table's write lock, so it names the held table.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn lock_wait_the_function_step_names_the_held_table() {
    use stair_bridge::provision::{ReturnsDdl, Volatility};
    let org = Org::create("lockfn").await;
    let (applied, _) = org.apply(vec![operational("ops", 1)]).await;
    assert!(applied.is_ok(), "{applied:?}");
    let writer = || {
        let mut function = count_over(&org, "touch", 1);
        function.spec.returns = ReturnsDdl::Void;
        function.spec.volatility = Volatility::Volatile;
        function.spec.body = format!("UPDATE public.\"t_{:032x}\" SET id = id", 1);
        function.relations.writes = function.relations.named.clone();
        function
    };
    let mut merge = org.merge_on(1).await;

    let held = run_functions(&org, vec![writer()]).await;
    assert_eq!(busy_table(&held), format!("t_{:032x}", 1));
    assert_eq!(org.function_oids(["touch"]).await, [0]);
    // A function that only reads the table asks for no such lock.
    let reads = run_functions(&org, vec![count_over(&org, "row_count", 1)]).await;
    assert!(reads.is_ok(), "{reads:?}");

    merge.commit().await.expect("release");
    let free = run_functions(&org, vec![writer()]).await;
    assert!(free.is_ok(), "{free:?}");
    assert_ne!(org.function_oids(["touch"]).await, [0]);
    merge.close().await;
    org.drop_own().await;
}

/// V10 (P13.13 D1, DL-4): the login of another project connects to no database that is being
/// made. The apply stops after step 1, before step 2 revokes anything from `PUBLIC`.
#[tokio::test]
#[ignore = "needs the operator Postgres (STAIR_ORG_PG_*)"]
async fn p1313_a_new_database_is_closed_to_other_logins_from_its_first_moment() {
    let org = Org::create("closed").await;
    let egress = names::storage::egress_role(&org.id);
    let other = format!("p1313_other_{}", std::process::id());
    org.run(None, &format!("CREATE ROLE {egress}")).await;
    org.run(
        None,
        &format!("CREATE ROLE {other} LOGIN PASSWORD 'p1313other'"),
    )
    .await;

    let (stopped, _) = org.apply(Vec::new()).await;
    assert_eq!(
        permanent(&stopped),
        (egress.as_str(), "egress role not ours")
    );
    let mut login = setup_config(Some(&org.database));
    login.user.clone_from(&other);
    login.password = stair_bridge::Secret::new("p1313other".to_owned());
    let refused = login.connect().await.err().expect("refused");
    assert_eq!(refused.sqlstate(), "42501");

    org.drop_own().await;
    org.run(None, &format!("DROP ROLE {egress}")).await;
    org.run(None, &format!("DROP ROLE {other}")).await;
}
