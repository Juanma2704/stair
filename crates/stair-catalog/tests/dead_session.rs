// SPDX-License-Identifier: Apache-2.0
//! Resilience R1, live row RV3: the lock probe gives up on a half-open
//! session within its deadline. `#[ignore]`; needs a real Postgres and
//! `--test-threads=1` (session advisory lock):
//!
//! ```text
//! STAIR_CATALOG_TEST_POSTGRES_URL=postgres://postgres:stair@localhost/postgres \
//!     cargo test -p stair-catalog --test dead_session -- --ignored --test-threads=1
//! ```
//!
//! RV1 and RV4 are unit tests in `src/postgres.rs`, beside the live check
//! that the server applies the four settings on the lock and pool sessions.

use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use stair_catalog::{CatalogStoreBackend, CatalogUrl, LostReason, SqlJobSpecStore, StoreOptions};
use tokio::time::{sleep, timeout};

#[path = "support/hold_proxy.rs"]
mod hold_proxy;

/// `STAIR` as the advisory-lock key (`postgres.rs`).
const ADVISORY_LOCK_KEY: i64 = 0x434f_534d_4f53;

fn require_pg_url() -> String {
    const VAR: &str = "STAIR_CATALOG_TEST_POSTGRES_URL";
    std::env::var(VAR).unwrap_or_else(|_| panic!("blocked: {VAR} is not set"))
}

fn backend(url: &str) -> CatalogStoreBackend {
    CatalogStoreBackend::Sql {
        url: CatalogUrl::parse(url).unwrap_or_else(|e| panic!("valid catalog url: {e}")),
    }
}

async fn lock_is_free(admin: &mut PgConnection) -> bool {
    let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(ADVISORY_LOCK_KEY)
        .fetch_one(&mut *admin)
        .await
        .expect("try the lock");
    if free {
        sqlx::query("SELECT pg_advisory_unlock($1)")
            .bind(ADVISORY_LOCK_KEY)
            .execute(&mut *admin)
            .await
            .expect("unlock");
    }
    free
}

/// V2 (D1): a holder that stops answering without closing, as under SIGSTOP,
/// loses the lock: Postgres ends its idle session. Its TCP stack still answers,
/// so only that limit can free the lock.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn p1311_a_silent_holder_loses_the_lock_within_15s() {
    let url = require_pg_url();
    let proxy = hold_proxy::HoldProxy::start(hold_proxy::upstream_of(&url).await).await;
    let store = SqlJobSpecStore::connect(backend(&proxy.route(&url)))
        .await
        .expect("connect through the proxy");
    let mut admin = PgConnection::connect(&url).await.expect("admin connection");
    assert!(!lock_is_free(&mut admin).await, "the store holds the lock");

    proxy.hold();
    let freed = timeout(Duration::from_secs(15), async {
        while !lock_is_free(&mut admin).await {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    assert!(freed.is_ok(), "the silent holder kept the lock for 15 s");
    drop(store);
    proxy.release();
}

/// V2, the good case: a healthy holder queries every second and keeps the lock
/// far past the 10 s idle limit.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn p1311_a_healthy_holder_keeps_the_lock_for_30s() {
    let url = require_pg_url();
    let store = SqlJobSpecStore::connect(backend(&url))
        .await
        .expect("connect");
    let mut admin = PgConnection::connect(&url).await.expect("admin connection");

    let lost = timeout(Duration::from_secs(30), store.ownership_lost()).await;
    assert!(lost.is_err(), "a healthy holder lost the lock: {lost:?}");
    assert!(!lock_is_free(&mut admin).await);
}

/// RV3: hold the lock connection's traffic both ways; with the default
/// bounds (probe every 1 s, deadline 5 s) the store reports `LockSession`
/// within 6 s, 7 s allowed, and not before the deadline could have passed.
#[tokio::test]
#[ignore = "requires a real Postgres; see this file's module docs"]
async fn dead_session_probe_gives_up_within_its_deadline() {
    let url = require_pg_url();
    let proxy = hold_proxy::HoldProxy::start(hold_proxy::upstream_of(&url).await).await;
    let options = StoreOptions::default();
    let store = SqlJobSpecStore::connect_with(backend(&proxy.route(&url)), options.clone())
        .await
        .expect("connect through the proxy");

    proxy.hold();
    let started = Instant::now();
    let reason = timeout(Duration::from_secs(7), store.ownership_lost())
        .await
        .expect("LockSession within the probe deadline plus one interval");
    let took = started.elapsed();
    assert_eq!(reason, LostReason::LockSession);
    assert!(
        took >= options.lock_probe_deadline - Duration::from_millis(500),
        "lost after {took:?}: an error, not the deadline"
    );

    // Release so the proxy closes the upstream session and frees the lock.
    drop(store);
    proxy.release();
    let mut admin = PgConnection::connect(&url).await.expect("admin connection");
    for _ in 0..100 {
        if lock_is_free(&mut admin).await {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("the lock stayed held after the proxy released");
}
