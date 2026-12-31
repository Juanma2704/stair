// SPDX-License-Identifier: Apache-2.0
//! P12.38 ticket 4, live: the controller's CDC provisioning (steps 2, 3 and 5) and the reconciler's
//! reads of `stair_meta`, against a real Postgres with `wal_level = logical`.
//!
//! `provision` and `cdc` are private modules of the controller library, so this target compiles
//! them from source, as `live_provision` does.
//!
//! Needs a disposable Postgres 16+, never production data:
//!
//! - `STAIR_ORG_PG_HOST`, `_PORT`, `_USER`, `_PASSWORD_SECRET`: the owning role, with
//!   `CREATEDB, CREATEROLE, REPLICATION` (only a REPLICATION holder may grant it to the relay
//!   role, PD11).
//! - `STAIR_ORG_PG_SETUP_URL`: a superuser URL, used to create the operator's roles, to inject
//!   drift and to clean up.
//! - `STAIR_SECRETS_DIR`: the directory the owner's password secret is read from.
//!
//! ```text
//! cargo nextest run -p stair-controller -j 4 --run-ignored all -E 'binary(live_cdc)'
//! ```
//!
//! Without the database a test panics `blocked`: it is not a pass.

#![allow(dead_code, unused_imports)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use stair_bridge::provision::render_cdc_off;
use stair_bridge::{PgConfig, PgSession, SecretName, SslMode};
use stair_catalog::{
    ColdProjection, ColumnId, ColumnLabel, DerivationOrigin, DerivationRoute, FrozenColumn,
    FrozenSchema, FrozenType, OrgId, RowClass, SchemaVersion, TableId, TableMeta, TablePlacement,
};
use stair_log::{LogProvision, MemLog, StreamId};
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
#[path = "../src/cdc/config.rs"]
mod cdc_config;
#[path = "../src/cdc/generation.rs"]
mod cdc_generation;
#[path = "../src/cdc/requests.rs"]
mod cdc_requests;
#[path = "../src/provision/mod.rs"]
mod provision;
mod cdc {
    pub(crate) use crate::cdc_config as config;
    pub(crate) use crate::cdc_generation as generation;
    pub(crate) use crate::cdc_requests as requests;

    pub(crate) fn unavailable(
        object: &str,
        err: stair_bridge::WriteError,
    ) -> crate::provision::OrgFailure {
        crate::provision::OrgFailure::Permanent {
            object: format!("{object}: {}", err.redacted_message()),
            reason: "org database refused",
        }
    }
}

use cdc::requests::{self, Reason};
use config::OrgDbAdmin;
use names::storage::PublicationKind;
use provision::{
    CdcPlan, DeclaredKind, DeclaredTable, OrgFailure, OrgPlan, PublishFailed, RunLogKind,
    TableOutcome, TablePublisher, apply_org,
};

static NEXT: AtomicU32 = AtomicU32::new(0);
const MAX_MESSAGE_BYTES: i32 = 589_824;

fn blocked(variable: &str) -> ! {
    panic!(
        "blocked: {variable} is not set; the CDC provisioning journey needs the operator Postgres"
    );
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
            credentials::Credentials::new(std::sync::Arc::new(store), std::sync::Arc::new(sealer))
        })
        .join()
        .expect("credential setup")
    })
    .clone()
}

async fn setup(database: Option<&str>) -> PgSession {
    let mut config = PgConfig::from_url(&var("STAIR_ORG_PG_SETUP_URL")).expect("setup url");
    if let Some(database) = database {
        config.database = database.to_owned();
    }
    config.connect().await.expect("setup session")
}

fn lr(n: u128) -> TableId {
    TableId(Uuid::from_u128(n))
}

fn column(id: u32, name: &str, ty: FrozenType) -> FrozenColumn {
    let one = SchemaVersion(NonZeroU32::MIN);
    FrozenColumn {
        id: ColumnId(id),
        name: ColumnLabel(name.to_owned()),
        ty,
        nullable: id != 1,
        parse_presence: None,
        position: None,
        added_in: one,
        dropped_in: None,
        retyped_from: None,
        type_history: Vec::new(),
        cold: ColdProjection::Mapped,
    }
}

/// `id bigint` (the key) and `ts timestamp`, which D-CDC9 bounds to years 1 to 9999.
fn schema(n: u128) -> FrozenSchema {
    FrozenSchema {
        table_id: lr(n),
        schema_version: SchemaVersion(NonZeroU32::MIN),
        base_schema_version: None,
        max_column_id: ColumnId(2),
        columns: vec![
            column(1, "id", FrozenType::Bigint),
            column(2, "ts", FrozenType::Timestamp),
        ],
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

/// An Operational table with no key (D-RW29): the same columns, an empty key.
fn keyless(name: &str, n: u128) -> DeclaredTable {
    let mut table = operational(name, n);
    if let DeclaredKind::Operational { schema, .. } = &mut table.kind {
        schema.table.key = Vec::new();
    }
    table
}

fn operational(name: &str, n: u128) -> DeclaredTable {
    DeclaredTable {
        name: name.to_owned(),
        table_id: lr(n),
        definition_version: 1,
        kind: DeclaredKind::Operational {
            schema: schema(n),
            relation: names::storage::operational_relation(lr(n)),
            synced: None,
        },
        indexes: Vec::new(),
        dataset: stair_org::names::Dataset::default_dataset(),
        old_spelling: false,
    }
}

#[derive(Default)]
struct Recorder {
    seen: Vec<(String, String)>,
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
        Ok(())
    }

    async fn run_log_done(&mut self, _: RunLogKind) {}
}

struct Org {
    id: OrgId,
    database: String,
    roles: stair_bridge::provision::OrgRoles,
}

impl Org {
    async fn create(label: &str) -> Self {
        let n = NEXT.fetch_add(1, Ordering::SeqCst);
        let id = OrgId::new(format!("cdc4-{}-{label}-{n}", std::process::id()));
        let owner = var("STAIR_ORG_PG_USER");
        let roles = names::storage::org_roles(&id, &owner);
        let database = names::storage::org_database(&id);
        let relay = names::storage::relay_role(&id);
        let mut su = setup(None).await;
        for role in [&roles.writer, &roles.table_api] {
            su.execute(&format!("DROP ROLE IF EXISTS {role}"))
                .await
                .expect("drop stale role");
        }
        su.execute(&format!("DROP ROLE IF EXISTS {relay}"))
            .await
            .ok();
        su.close().await;
        Self {
            id,
            database,
            roles,
        }
    }

    fn plan(&self, tables: Vec<DeclaredTable>, cdc: bool) -> OrgPlan {
        let cdc = cdc.then(|| CdcPlan {
            relay: names::storage::relay_role(&self.id),
            main_publication: names::storage::cdc_publication(&self.id, PublicationKind::Main),
            insert_publication: names::storage::cdc_publication(&self.id, PublicationKind::Insert),
            streams: tables
                .iter()
                .map(|table| {
                    (
                        table.table_id,
                        names::storage::cdc_stream(&self.id, table.table_id, 0),
                    )
                })
                .collect(),
            max_message_bytes: MAX_MESSAGE_BYTES,
        });
        OrgPlan {
            org: self.id.clone(),
            tables,
            cdc,
            egress: false,
            outputs: Vec::new(),
            first_admin: None,
            output_grant: None,
        }
    }

    async fn apply(
        &self,
        tables: Vec<DeclaredTable>,
        cdc: bool,
    ) -> (Result<(), OrgFailure>, Recorder, MemLog) {
        let log = MemLog::new(6);
        let mut recorder = Recorder::default();
        let out = apply_org(
            &self.plan(tables, cdc),
            &admin(),
            &log,
            false,
            Instant::now() + Duration::from_secs(120),
            &mut recorder,
        )
        .await;
        (out, recorder, log)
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

    async fn run_in_org(&self, sql: &str) {
        let mut su = setup(Some(&self.database)).await;
        for statement in sql.split(';') {
            su.execute(statement).await.expect(statement);
        }
        su.close().await;
    }

    /// The owning role's session on the org database, as the reconciler opens it.
    async fn owner(&self) -> PgSession {
        let password = stair_bridge::SecretSource::from_env()
            .resolve(&admin().password)
            .expect("owner secret");
        let mut config = PgConfig::new(
            admin().host.as_str(),
            admin().port,
            admin().user.as_str(),
            password,
            self.database.as_str(),
        );
        config.ssl_mode = SslMode::Disabled;
        config.connect().await.expect("owner session")
    }

    /// The relay role's session, with the password the controller stored: the one a worker is
    /// given by `GetRoleCredential` (P12.44 D3).
    async fn relay(&self) -> PgSession {
        let relay = names::storage::relay_role(&self.id);
        let row = stored_role(&relay)
            .await
            .expect("the controller stored the relay's password");
        let password = credentials()
            .sealer
            .open(&row.key_id, &credentials::role_context(&relay), &row.sealed)
            .expect("the relay's password opens");
        let mut config = PgConfig::new(
            admin().host.as_str(),
            admin().port,
            relay.as_str(),
            password,
            self.database.as_str(),
        );
        config.ssl_mode = SslMode::Disabled;
        config.connect().await.expect("relay session")
    }

    async fn cleanup(&self) {
        let relay = names::storage::relay_role(&self.id);
        let mut su = setup(None).await;
        su.execute(&format!(
            "DROP DATABASE IF EXISTS {} WITH (FORCE)",
            self.database
        ))
        .await
        .expect("drop database");
        for role in [&self.roles.writer, &self.roles.table_api, &relay] {
            su.execute(&format!("DROP ROLE IF EXISTS {role}"))
                .await
                .expect("drop role");
        }
        su.execute("DROP ROLE IF EXISTS stair_table_reader")
            .await
            .ok();
        su.close().await;
    }
}

async fn stored_role(role: &str) -> Option<stair_catalog::RoleRow> {
    credentials().store.role(role).await.expect("store")
}

fn relation(n: u128) -> String {
    format!("public.\"t_{:032x}\"", n)
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_steps_2_3_and_5_provision_the_relay_and_a_rerun_changes_nothing() {
    let org = Org::create("steps").await;
    let relay = names::storage::relay_role(&org.id);
    let publication = names::storage::cdc_publication(&org.id, PublicationKind::Main);

    let (out, recorder, log) = org.apply(vec![operational("ledger", 1)], true).await;

    assert!(out.is_ok(), "{out:?}");
    assert_eq!(recorder.seen, [("ledger".to_owned(), "ready".to_owned())]);
    assert_eq!(
        org.scalar(
            None,
            &format!("SELECT count(*) FROM pg_roles WHERE rolname = '{relay}' AND rolcanlogin AND rolreplication")
        )
        .await,
        1,
        "the relay role: LOGIN REPLICATION"
    );
    org.relay().await.close().await;
    assert_eq!(
        org.org_scalar(
            "SELECT count(*) FROM pg_tables WHERE schemaname = 'stair_meta' \
             AND tablename IN ('cdc_progress', 'cdc_table_progress', 'cdc_request')"
        )
        .await,
        3
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = '{publication}' \
             AND tablename = 't_{:032x}'",
            1
        ))
        .await,
        1,
        "the relation is in the org's explicit publication"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication WHERE pubname = '{publication}' AND puballtables"
        ))
        .await,
        0,
        "CDC-L5: never every table"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_class WHERE oid = '{}'::regclass AND relreplident = 'f'",
            relation(1)
        ))
        .await,
        1,
        "REPLICA IDENTITY FULL"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_constraint WHERE conrelid = '{}'::regclass \
             AND conname LIKE 'stair\\_cdc\\_%' AND convalidated",
            relation(1)
        ))
        .await,
        1,
        "the timestamp bound, validated; fixed-width columns need no row bound"
    );
    assert!(
        log.describe(&names::storage::cdc_stream(&org.id, lr(1), 0))
            .await
            .expect("describe")
            .is_some(),
        "generation 0's stream exists before the table is reported"
    );

    let (again, recorder, _) = org.apply(vec![operational("ledger", 1)], true).await;

    assert!(again.is_ok(), "{again:?}");
    assert_eq!(recorder.seen, [("ledger".to_owned(), "ready".to_owned())]);
    org.cleanup().await;
}

// V31
#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_the_preflight_refuses_a_first_enable_and_an_enabled_org_skips_it() {
    let enabled = Org::create("pre-a").await;
    let (first, _, _) = enabled.apply(vec![operational("ledger", 1)], true).await;
    assert!(first.is_ok(), "{first:?}");

    // Leave one free slot: a first enable now fails its capacity check.
    let free = enabled
        .scalar(
            None,
            "SELECT current_setting('max_replication_slots')::int8 \
             - (SELECT count(*) FROM pg_replication_slots)",
        )
        .await;
    let fillers: Vec<String> = (0..free - 1)
        .map(|n| format!("cdc_pre_{}_{n}", std::process::id()))
        .collect();
    for slot in &fillers {
        enabled
            .scalar(
                None,
                &format!(
                    "SELECT count(*) FROM pg_create_logical_replication_slot('{slot}', 'pgoutput')"
                ),
            )
            .await;
    }

    let (again, _, _) = enabled.apply(vec![operational("ledger", 1)], true).await;
    let fresh = Org::create("pre-b").await;
    let (refused, _, _) = fresh.apply(vec![operational("ledger", 2)], true).await;

    for slot in &fillers {
        enabled
            .scalar(
                None,
                &format!("SELECT count(*) FROM (SELECT pg_drop_replication_slot('{slot}')) d"),
            )
            .await;
    }
    enabled.cleanup().await;
    fresh.cleanup().await;
    assert!(
        again.is_ok(),
        "an enabled org skips the preflight: {again:?}"
    );
    match refused {
        Err(OrgFailure::Refused { reason }) => {
            assert!(reason.contains("free replication slots"), "{reason}");
        }
        other => panic!("a first enable must be refused: {other:?}"),
    }
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_a_row_a_check_refuses_fails_the_apply_naming_the_table_and_column() {
    let org = Org::create("check").await;
    let (first, ..) = org.apply(vec![operational("ledger", 1)], false).await;
    assert!(first.is_ok(), "{first:?}");
    org.run_in_org(&format!(
        "INSERT INTO {} (id, ts) VALUES (1, '12000-01-01')",
        relation(1)
    ))
    .await;

    let (out, ..) = org.apply(vec![operational("ledger", 1)], true).await;

    match out {
        Err(OrgFailure::Permanent { object, reason }) => {
            assert_eq!(
                (object.as_str(), reason),
                ("ledger.ts", "cdc check refused")
            );
        }
        other => panic!("expected a refusal naming the column, got {other:?}"),
    }
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication_tables WHERE tablename = 't_{:032x}'",
            1
        ))
        .await,
        0,
        "the refused step 5 rolled back: the relation is not published"
    );
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_the_reconcilers_reads_round_trip_what_the_relay_role_writes() {
    let org = Org::create("requests").await;
    let (out, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(out.is_ok(), "{out:?}");
    let hex = format!("{:032x}", 1);
    {
        let mut relay = org.relay().await;
        relay
            .execute(&format!(
                "INSERT INTO stair_meta.cdc_request (reason, tables, detail) \
                 VALUES ('SlotLost', ARRAY[decode('{hex}', 'hex')], '42501 permission denied')"
            ))
            .await
            .expect("the relay may insert a request");
        relay
            .execute(&format!(
                "INSERT INTO stair_meta.cdc_table_progress \
                 (table_id, generation, relation_oid, boundary, copy_lsn, copy_rows) \
                 VALUES (decode('{hex}', 'hex'), 1, 0, ''::bytea, '0/16B3748', 3)"
            ))
            .await
            .expect("the relay may write progress");
        assert!(
            relay
                .execute("UPDATE stair_meta.cdc_request SET answered_at = now()")
                .await
                .is_err(),
            "only the owning role answers"
        );
        relay.close().await;
    }
    let mut owner = org.owner().await;

    let polled = requests::poll(&mut owner).await.expect("poll");
    assert_eq!(polled.len(), 1);
    assert_eq!(polled[0].reason, Reason::SlotLost);
    assert_eq!(polled[0].tables, [lr(1)]);
    assert_eq!(polled[0].detail.as_deref(), Some("42501 permission denied"));
    let copies = requests::copies(&mut owner).await.expect("copies");
    assert_eq!(copies.len(), 1);
    assert_eq!(
        (copies[0].table, copies[0].generation, copies[0].copied),
        (
            lr(1),
            1,
            Some(cdc::generation::Copied {
                lsn: 0x16B_3748,
                rows: 3
            })
        )
    );
    let spec = stair_catalog::SpecRelation {
        schema: "public".to_owned(),
        table: format!("t_{:032x}", 1),
    };
    assert_eq!(
        requests::live_columns(&mut owner, &spec)
            .await
            .expect("columns"),
        ["id", "ts"]
    );

    requests::answer(&mut owner, polled[0].id)
        .await
        .expect("answer");
    assert!(requests::poll(&mut owner).await.expect("poll").is_empty());
    requests::reset(&mut owner).await.expect("reset");
    assert!(
        requests::copies(&mut owner)
            .await
            .expect("copies")
            .is_empty()
    );
    owner.close().await;
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_off_drops_the_publication_and_the_slot_and_a_repeat_is_a_no_op() {
    let org = Org::create("off").await;
    let (out, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(out.is_ok(), "{out:?}");
    let slot = names::storage::cdc_slot(&org.id);
    let publication = names::storage::cdc_publication(&org.id, PublicationKind::Main);
    let insert_publication = names::storage::cdc_publication(&org.id, PublicationKind::Insert);
    org.run_in_org(&format!(
        "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')"
    ))
    .await;
    let mut owner = org.owner().await;

    for _ in 0..2 {
        for statement in render_cdc_off(&publication, &insert_publication, &slot).expect("off") {
            owner
                .execute_statement(&statement)
                .await
                .expect("off statement");
        }
    }
    owner.close().await;

    assert_eq!(
        org.scalar(
            None,
            &format!("SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{slot}'")
        )
        .await,
        0
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication WHERE pubname = '{publication}'"
        ))
        .await,
        0
    );
    org.cleanup().await;
}

/// V10, provisioning half: an apply with a CDC plan (`settings.cdc` true) leaves the publication;
/// the slot the relay creates lives until the off statements the reconciler runs when the stored
/// document says false; an apply with no plan then takes the relay away. The decision itself is
/// `cdc::tests::cdc_setting_journey`.
#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_setting_journey() {
    let org = Org::create("setting").await;
    let slot = names::storage::cdc_slot(&org.id);
    let publication = names::storage::cdc_publication(&org.id, PublicationKind::Main);
    let insert_publication = names::storage::cdc_publication(&org.id, PublicationKind::Insert);
    let slots = format!("SELECT count(*) FROM pg_replication_slots WHERE slot_name = '{slot}'");
    let publications =
        format!("SELECT count(*) FROM pg_publication WHERE pubname = '{publication}'");

    let (on, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(on.is_ok(), "{on:?}");
    org.run_in_org(&format!(
        "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')"
    ))
    .await;
    assert_eq!(org.scalar(None, &slots).await, 1, "the slot while on");
    assert_eq!(org.org_scalar(&publications).await, 1);

    let mut owner = org.owner().await;
    for statement in render_cdc_off(&publication, &insert_publication, &slot).expect("off") {
        owner.execute_statement(&statement).await.expect("off");
    }
    owner.close().await;
    let (off, ..) = org.apply(Vec::new(), false).await;

    assert!(off.is_ok(), "{off:?}");
    assert_eq!(org.scalar(None, &slots).await, 0, "no slot once off");
    assert_eq!(org.org_scalar(&publications).await, 0);
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_an_apply_with_no_cdc_plan_drops_the_relay_and_its_audits_pass() {
    let org = Org::create("norelay").await;
    let relay = names::storage::relay_role(&org.id);
    let (out, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(out.is_ok(), "{out:?}");
    let roles = |name: &str| format!("SELECT count(*) FROM pg_roles WHERE rolname = '{name}'");
    assert_eq!(
        org.scalar(None, &roles(&relay)).await,
        1,
        "the relay exists"
    );

    // The last Operational table left the document, or `settings.cdc` went off: no CDC plan.
    let (again, ..) = org.apply(Vec::new(), false).await;

    assert!(again.is_ok(), "the audit sees no relay grant: {again:?}");
    assert_eq!(
        org.scalar(None, &roles(&relay)).await,
        0,
        "the relay role is gone"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication WHERE pubname = '{}'",
            names::storage::cdc_publication(&org.id, PublicationKind::Main)
        ))
        .await,
        0
    );
    assert!(
        stored_role(&relay).await.is_none(),
        "the relay's stored password went with the role"
    );
    let (back, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(
        back.is_ok(),
        "a later CDC apply makes the relay again: {back:?}"
    );
    org.relay().await.close().await;
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn cdc_a_progress_row_from_a_newer_epoch_than_the_config_is_reset_and_an_older_one_kept() {
    let org = Org::create("stale").await;
    let (out, ..) = org.apply(vec![operational("ledger", 1)], true).await;
    assert!(out.is_ok(), "{out:?}");
    org.run_in_org(
        "INSERT INTO stair_meta.cdc_progress \
         (slot_epoch, slot, system_id, timeline, processed_through) VALUES (3, 's', 1, 1, '0/1')",
    )
    .await;
    let mut owner = org.owner().await;

    requests::reset_stale(&mut owner, 3)
        .await
        .expect("same epoch");
    requests::reset_stale(&mut owner, 4)
        .await
        .expect("older row");
    assert_eq!(
        org.org_scalar("SELECT count(*) FROM stair_meta.cdc_progress")
            .await,
        1,
        "a row at or below the config's epoch is the relay's own"
    );
    requests::reset_stale(&mut owner, 1)
        .await
        .expect("newer row");

    assert_eq!(
        org.org_scalar("SELECT count(*) FROM stair_meta.cdc_progress")
            .await,
        0,
        "a row above the config's epoch could never be used"
    );
    owner.close().await;
    org.cleanup().await;
}

fn publication_flags(name: &str) -> String {
    format!(
        "SELECT count(*) FROM pg_publication WHERE pubname = '{name}' AND NOT puballtables \
         AND pubinsert AND pubtruncate AND pubupdate = {update} AND pubdelete = {update}",
        update = !name.ends_with("_ins")
    )
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn keyless_table_has_no_primary_key_and_joins_the_insert_publication_only() {
    let org = Org::create("keyless").await;
    let main = names::storage::cdc_publication(&org.id, PublicationKind::Main);
    let insert = names::storage::cdc_publication(&org.id, PublicationKind::Insert);
    let tables = || vec![operational("keyed", 1), keyless("audit_log", 2)];

    let (first, recorder, _) = org.apply(tables(), true).await;
    let (second, again, _) = org.apply(tables(), true).await;

    assert!(first.is_ok() && second.is_ok(), "{first:?} {second:?}");
    let ready = [
        ("keyed".to_owned(), "ready".to_owned()),
        ("audit_log".to_owned(), "ready".to_owned()),
    ];
    assert_eq!(recorder.seen, ready);
    assert_eq!(again.seen, ready);
    for name in [&main, &insert] {
        assert_eq!(org.org_scalar(&publication_flags(name)).await, 1, "{name}");
    }
    let published = |publication: &str, n: u128| {
        format!(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = '{publication}' \
             AND tablename = 't_{n:032x}'"
        )
    };
    assert_eq!(org.org_scalar(&published(&main, 1)).await, 1);
    assert_eq!(org.org_scalar(&published(&insert, 1)).await, 0);
    assert_eq!(org.org_scalar(&published(&insert, 2)).await, 1);
    assert_eq!(org.org_scalar(&published(&main, 2)).await, 0);
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_constraint WHERE conrelid = '{}'::regclass AND contype = 'p'",
            relation(2)
        ))
        .await,
        0,
        "no primary key"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_class WHERE oid = '{}'::regclass AND relreplident = 'd'",
            relation(2)
        ))
        .await,
        1,
        "the default replica identity"
    );
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn keyless_publication_drift_and_a_hand_made_primary_key_defer_the_table() {
    let org = Org::create("keylessdrift").await;
    let main = names::storage::cdc_publication(&org.id, PublicationKind::Main);
    let insert = names::storage::cdc_publication(&org.id, PublicationKind::Insert);
    let (first, ..) = org.apply(vec![keyless("audit_log", 2)], true).await;
    assert!(first.is_ok(), "{first:?}");
    let deferred = |seen: &[(String, String)]| seen[0].1.clone();

    org.run_in_org(&format!(
        "ALTER PUBLICATION \"{main}\" ADD TABLE {}",
        relation(2)
    ))
    .await;
    let (_, recorder, _) = org.apply(vec![keyless("audit_log", 2)], true).await;
    assert_eq!(deferred(&recorder.seen), "deferred: publication audit");

    org.run_in_org(&format!(
        "ALTER PUBLICATION \"{main}\" DROP TABLE {}; \
         ALTER PUBLICATION \"{insert}\" SET (publish = 'insert, update, truncate')",
        relation(2)
    ))
    .await;
    let (_, recorder, _) = org.apply(vec![keyless("audit_log", 2)], true).await;
    assert_eq!(deferred(&recorder.seen), "deferred: publication audit");

    org.run_in_org(&format!(
        "ALTER PUBLICATION \"{insert}\" SET (publish = 'insert, truncate'); \
         ALTER TABLE {} ADD PRIMARY KEY (id)",
        relation(2)
    ))
    .await;
    let (_, recorder, _) = org.apply(vec![keyless("audit_log", 2)], true).await;
    assert_eq!(deferred(&recorder.seen), "deferred: relation audit");
    org.cleanup().await;
}

#[tokio::test]
#[ignore = "needs the operator Postgres with wal_level = logical"]
async fn keyless_relation_made_before_cdc_is_adopted_not_dropped() {
    let org = Org::create("keylessadopt").await;
    let insert = names::storage::cdc_publication(&org.id, PublicationKind::Insert);
    let relay = names::storage::relay_role(&org.id);
    let (before, ..) = org.apply(vec![keyless("audit_log", 2)], false).await;
    assert!(before.is_ok(), "{before:?}");
    let oid = org
        .org_scalar(&format!("SELECT '{}'::regclass::oid::bigint", relation(2)))
        .await;

    let (adopted, recorder, _) = org.apply(vec![keyless("audit_log", 2)], true).await;

    assert!(adopted.is_ok(), "{adopted:?}");
    assert_eq!(
        recorder.seen,
        [("audit_log".to_owned(), "ready".to_owned())]
    );
    assert_eq!(
        org.org_scalar(&format!("SELECT '{}'::regclass::oid::bigint", relation(2)))
            .await,
        oid,
        "the relation was not dropped"
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT count(*) FROM pg_publication_tables WHERE pubname = '{insert}' \
             AND tablename = 't_{:032x}'",
            2
        ))
        .await,
        1
    );
    assert_eq!(
        org.org_scalar(&format!(
            "SELECT (CASE WHEN has_table_privilege('{relay}', '{}', 'SELECT') THEN 1 ELSE 0 END)::bigint",
            relation(2)
        ))
        .await,
        1,
        "the relay can read it"
    );
    org.cleanup().await;
}
