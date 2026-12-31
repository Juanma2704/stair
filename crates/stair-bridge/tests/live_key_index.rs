// SPDX-License-Identifier: Apache-2.0
//! Live Lake key index storage as the writer role (P12.37 § 10.5 "Bridge storage", U-PIC10).
//!
//! Needs an operator-provided disposable Postgres, plain TCP:
//!
//! ```text
//! SERVING_POSTGRES_URL=postgres://postgres:postgres@localhost:5432/postgres \
//!   cargo test -p stair-bridge --features postgres,test-util \
//!   --test live_key_index -- --ignored --test-threads=1
//! ```
//!
//! Every test is `#[ignore]` and creates and drops its own database and roles.

#![cfg(feature = "postgres")]

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use stair_bridge::provision::{OrgRoles, render_key_index_purge, render_meta, render_org_database};
use stair_bridge::{
    ClaimRequest, CommitError, KEY_INDEX_CONFLICT, KeyEntry, KeyIndexStore, KeyIndexWrite,
    PartitionProgress, PgConfig, PgStore, Progress, ProgressStore, Secret, stored_position,
};
use tokio_postgres::Client;

const BLOCKED: &str =
    "blocked: the operator must set SERVING_POSTGRES_URL to a disposable Postgres";
const TABLE: [u8; 16] = [1; 16];
const OTHER: [u8; 16] = [2; 16];
const WRITER_PASSWORD: &str = "key-index-live";

fn url() -> String {
    match std::env::var("SERVING_POSTGRES_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => panic!("{BLOCKED}"),
    }
}

async fn client_for(url: &str, database: Option<&str>) -> Client {
    let mut config: tokio_postgres::Config = url.parse().expect("SERVING_POSTGRES_URL");
    if let Some(database) = database {
        config.dbname(database);
    }
    let (client, connection) = config
        .connect(tokio_postgres::NoTls)
        .await
        .expect("connect (is SERVING_POSTGRES_URL up?)");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

struct Fixture {
    admin: Client,
    database: String,
    roles: OrgRoles,
    store: PgStore,
    owner: Client,
}

impl Fixture {
    async fn create() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let url = url();
        let admin = client_for(&url, None).await;
        let database = format!(
            "keyidx_{}_{}",
            std::process::id(),
            COUNTER.fetch_add(1, Relaxed)
        );
        let owner_name: String = admin
            .query_one("SELECT current_user::text", &[])
            .await
            .expect("owner")
            .get(0);
        let roles = OrgRoles {
            owner: owner_name,
            writer: format!("{database}_writer"),
            table_api: format!("{database}_api"),
        };
        admin
            .batch_execute(render_org_database(&database).expect("ddl").sql())
            .await
            .expect("create database");
        admin
            .batch_execute(&format!(
                "CREATE ROLE \"{w}\" LOGIN PASSWORD '{WRITER_PASSWORD}'; CREATE ROLE \"{a}\" LOGIN; \
                 GRANT CONNECT ON DATABASE \"{database}\" TO \"{w}\"",
                w = roles.writer,
                a = roles.table_api
            ))
            .await
            .expect("roles");
        let owner = client_for(&url, Some(&database)).await;
        for statement in render_meta(&roles).expect("meta") {
            owner
                .batch_execute(statement.sql())
                .await
                .expect("meta DDL");
        }
        let operator = PgConfig::from_url(&url).expect("url");
        let mut writer = PgConfig::new(
            operator.host.as_str(),
            operator.port,
            roles.writer.as_str(),
            Secret::new(WRITER_PASSWORD.to_owned()),
            database.as_str(),
        );
        writer.ssl_mode = operator.ssl_mode;
        Self {
            admin,
            database,
            roles,
            store: PgStore::provisioned(writer),
            owner,
        }
    }

    async fn progress(&mut self, stream: &str) -> Progress {
        let state = self
            .store
            .claim(&ClaimRequest {
                writer: "w".to_owned(),
                stream: stream.to_owned(),
                partitions: vec![(0, Some(stored_position(b"i", 0)))],
            })
            .await
            .expect("claim");
        Progress {
            writer: "w".to_owned(),
            stream: stream.to_owned(),
            parts: vec![PartitionProgress {
                partition: 0,
                next: stored_position(b"i", 1),
                incarnation: state.parts[0].incarnation,
            }],
        }
    }

    async fn finish(self) {
        drop(self.store);
        drop(self.owner);
        // DROP DATABASE cannot share a batch with another statement.
        for sql in [
            format!("DROP DATABASE \"{}\" WITH (FORCE)", self.database),
            format!("DROP ROLE \"{}\"", self.roles.writer),
            format!("DROP ROLE \"{}\"", self.roles.table_api),
        ] {
            self.admin.batch_execute(&sql).await.expect("drop");
        }
    }
}

fn entry(key: &[u8], file: &str, pos: i64) -> KeyEntry {
    KeyEntry {
        key: key.to_vec(),
        file: file.to_owned(),
        pos,
    }
}

fn write<'a>(table: [u8; 16]) -> KeyIndexWrite<'a> {
    KeyIndexWrite {
        table,
        reset: false,
        clear_rows: &[],
        clear_keys: &[],
        set: &[],
        drop_files: &[],
        snapshot_id: None,
    }
}

async fn all(store: &mut PgStore, table: [u8; 16], keys: &[&[u8]]) -> Vec<KeyEntry> {
    let mut found = store.key_lookup(table, keys).await.expect("lookup");
    found.sort_by(|a, b| a.key.cmp(&b.key));
    found
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn key_index_lookup_set_move_clear_drop_and_stamp_as_the_writer_role() {
    let mut f = Fixture::create().await;
    let progress = f.progress("s").await;

    // Insert as the writer role: the identity column needs no sequence grant (U-PIC10).
    let set = [
        entry(b"a", "f1", 0),
        entry(b"b", "f1", 1),
        entry(b"c", "f2", 0),
    ];
    f.store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                set: &set,
                snapshot_id: Some(10),
                ..write(TABLE)
            },
        )
        .await
        .expect("set");
    assert_eq!(f.store.key_head(TABLE).await.expect("head"), Some(10));
    assert_eq!(f.store.key_head(OTHER).await.expect("head"), None);
    let found = all(&mut f.store, TABLE, &[b"a", b"c", b"absent"]).await;
    assert_eq!(
        found,
        [entry(b"a", "f1", 0), entry(b"c", "f2", 0)],
        "only found keys return"
    );

    // Move `a` to a new file, clear `b` by row and `c` by key; both old files empty, so drop them.
    let moved = [entry(b"a", "f3", 0)];
    let clear_rows: [(&str, i64); 1] = [("f1", 1)];
    let clear_keys: [&[u8]; 1] = [b"c"];
    f.store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                set: &moved,
                clear_rows: &clear_rows,
                clear_keys: &clear_keys,
                drop_files: &["f1", "f2"],
                snapshot_id: Some(11),
                ..write(TABLE)
            },
        )
        .await
        .expect("move, clear and drop");
    assert_eq!(
        all(&mut f.store, TABLE, &[b"a", b"b", b"c"]).await,
        [entry(b"a", "f3", 0)]
    );
    assert_eq!(f.store.key_head(TABLE).await.expect("head"), Some(11));

    // A drop of a file that still has entries fails and loses nothing.
    let err = f
        .store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                drop_files: &["f3"],
                ..write(TABLE)
            },
        )
        .await
        .expect_err("a live file");
    assert!(
        matches!(
            err,
            CommitError::Permanent {
                redacted_message: KEY_INDEX_CONFLICT,
                ..
            }
        ),
        "{err:?}"
    );
    assert_eq!(all(&mut f.store, TABLE, &[b"a"]).await.len(), 1);
    f.finish().await;
}

#[tokio::test]
#[ignore = "needs SERVING_POSTGRES_URL"]
async fn key_index_fence_conflict_and_reset() {
    let mut f = Fixture::create().await;
    let mut progress = f.progress("s").await;
    let seed = [entry(b"a", "f1", 0)];
    f.store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                set: &seed,
                snapshot_id: Some(1),
                ..write(TABLE)
            },
        )
        .await
        .expect("seed");
    let other = [entry(b"x", "g1", 0)];
    f.store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                set: &other,
                snapshot_id: Some(5),
                ..write(OTHER)
            },
        )
        .await
        .expect("other table");

    // A second key onto an occupied (file, pos): conflict, rolled back, stamp unchanged.
    let clash = [entry(b"z", "f1", 0)];
    let err = f
        .store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                set: &clash,
                snapshot_id: Some(2),
                ..write(TABLE)
            },
        )
        .await
        .expect_err("two keys, one row");
    assert!(
        matches!(err, CommitError::Permanent { redacted_message: KEY_INDEX_CONFLICT, ref sqlstate, .. } if sqlstate == "23505"),
        "{err:?}"
    );
    assert_eq!(f.store.key_head(TABLE).await.expect("head"), Some(1));
    assert!(all(&mut f.store, TABLE, &[b"z"]).await.is_empty());

    // A newer claim fences the older incarnation: nothing is written.
    let stale = progress.clone();
    progress = f.progress("s").await;
    let fenced = [entry(b"q", "f9", 0)];
    let err = f
        .store
        .commit_key_index(
            &stale,
            &KeyIndexWrite {
                set: &fenced,
                snapshot_id: Some(3),
                ..write(TABLE)
            },
        )
        .await
        .expect_err("fenced");
    assert!(matches!(err, CommitError::Fenced), "{err:?}");
    assert!(all(&mut f.store, TABLE, &[b"q"]).await.is_empty());

    // Reset empties one table and leaves the other, and its stamp.
    f.store
        .commit_key_index(
            &progress,
            &KeyIndexWrite {
                reset: true,
                ..write(TABLE)
            },
        )
        .await
        .expect("reset");
    assert_eq!(f.store.key_head(TABLE).await.expect("head"), None);
    assert!(all(&mut f.store, TABLE, &[b"a"]).await.is_empty());
    assert_eq!(all(&mut f.store, OTHER, &[b"x"]).await.len(), 1);
    assert_eq!(f.store.key_head(OTHER).await.expect("head"), Some(5));

    // The purge the controller runs deletes the rest for one table id.
    for statement in render_key_index_purge(OTHER) {
        let sql = statement
            .sql()
            .replace("$1::text", &format!("'{}'", "02".repeat(16)));
        f.owner.batch_execute(&sql).await.expect("purge");
    }
    assert_eq!(f.store.key_head(OTHER).await.expect("head"), None);
    f.finish().await;
}
