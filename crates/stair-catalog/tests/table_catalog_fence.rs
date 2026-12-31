// SPDX-License-Identifier: Apache-2.0
//! Fence and backend-failure rows E17 and E18 (P7.15B ticket 11), SQLite only.
//! Each row has a control: the same three calls succeed before the fault.

use std::path::PathBuf;
use std::time::Duration;

use sqlx::{Connection, SqliteConnection, query};
use stair_catalog::{
    CatalogStoreBackend, CatalogUrl, OrgId, SqlJobSpecStore, StoreOptions, TableCatalog, TableId,
    TableLookup, TableReadError, TableSelection,
};
use tokio::time::timeout;

#[path = "support/history.rs"]
mod history;

use history::{History, ORG, uuid};

const LIMIT: Duration = Duration::from_secs(10);

struct TempDb(PathBuf);

impl TempDb {
    fn new(tag: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        Self(std::env::temp_dir().join(format!(
            "stair_table_fence_{tag}_{}_{nanos}.db",
            std::process::id()
        )))
    }

    fn url(&self) -> String {
        format!("sqlite://{}", self.0.display())
    }
}

impl Drop for TempDb {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}

async fn connect(db: &TempDb) -> SqlJobSpecStore {
    let backend = CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(&db.url()).expect("valid catalog url"),
    };
    let options = StoreOptions {
        lock_probe_interval: Duration::from_millis(100),
        ..StoreOptions::default()
    };
    SqlJobSpecStore::connect_with(backend, options)
        .await
        .expect("connect sqlite store")
}

fn org() -> OrgId {
    OrgId::new(ORG)
}

fn lr() -> TableId {
    TableId(uuid(1))
}

/// The two table calls, in the order the rows name them.
async fn three_reads(store: &SqlJobSpecStore) -> [Result<TableLookup, TableReadError>; 2] {
    [
        store.table(&org(), lr(), TableSelection::Published).await,
        store
            .dependents(&org(), lr())
            .await
            .map(|_| TableLookup::Absent),
    ]
}

/// Fixture: one Live Table with one Generation row.
async fn seed(db: &TempDb) {
    let conn = SqliteConnection::connect(&db.url())
        .await
        .expect("raw sqlite");
    let mut history = History::new(conn);
    history.table(1, "Live", &[(1, "Generation")]).await;
}

// E17
#[tokio::test]
async fn e17_second_owner_fences_the_first_and_control_reads_succeed() {
    let db = TempDb::new("e17");
    let first = connect(&db).await;
    seed(&db).await;

    let control = three_reads(&first).await;
    for result in &control {
        assert!(result.is_ok(), "control read before takeover: {result:?}");
    }

    let second = connect(&db).await;

    for result in three_reads(&first).await {
        assert!(
            matches!(result, Err(TableReadError::Fenced)),
            "stale owner must be fenced, got {result:?}"
        );
    }
    timeout(LIMIT, first.ownership_lost())
        .await
        .expect("Fenced resolves ownership_lost");

    for result in three_reads(&second).await {
        assert!(result.is_ok(), "new owner reads: {result:?}");
    }
}

// E18
#[tokio::test]
async fn e18_renamed_stair_table_is_unknown_for_both() {
    let db = TempDb::new("e18");
    let store = connect(&db).await;
    seed(&db).await;

    for result in three_reads(&store).await {
        assert!(result.is_ok(), "control read before rename: {result:?}");
    }

    let mut raw = SqliteConnection::connect(&db.url())
        .await
        .expect("raw sqlite");
    query("ALTER TABLE stair_table RENAME TO lr_moved")
        .execute(&mut raw)
        .await
        .expect("rename");

    for result in three_reads(&store).await {
        assert!(
            matches!(result, Err(TableReadError::Unknown(_))),
            "renamed table must be Unknown, got {result:?}"
        );
    }
}

/// V12: a table read on the old owner is fenced after a second connect takes the fence.
#[tokio::test]
async fn table_read_after_takeover_is_fenced() {
    let db = TempDb::new("takeover");
    let first = connect(&db).await;
    seed(&db).await;
    let before = first.table(&org(), lr(), TableSelection::Published).await;
    assert!(before.is_ok(), "table read before takeover: {before:?}");
    let _second = connect(&db).await;
    let after = first.table(&org(), lr(), TableSelection::Published).await;
    assert!(
        matches!(after, Err(TableReadError::Fenced)),
        "table read after takeover must be Fenced, got {after:?}"
    );
}
