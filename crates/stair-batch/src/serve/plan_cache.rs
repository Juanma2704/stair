// SPDX-License-Identifier: Apache-2.0
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use datafusion::dataframe::DataFrame;
use tokio::time::Instant;

use super::QueryError;
use super::session::AdHocSession;

/// Most statements the cache keeps. The oldest goes first (LQ2).
const PLAN_CACHE_MAX_ENTRIES: usize = 256;

/// How long a planned statement stays takeable. A table dropped inside this window can still be
/// read by the `stream` that takes it, as a read already planned would be (LQ2).
const PLAN_CACHE_MAX_AGE: Duration = Duration::from_secs(10);

/// A statement's logical plan and the session it was planned on. The plan holds the resolved
/// table providers, so taking it skips the table lookup.
pub(super) struct PlannedStatement {
    session: AdHocSession,
    dataframe: DataFrame,
}

impl PlannedStatement {
    pub(super) async fn plan(session: AdHocSession, sql: &str) -> Result<Self, QueryError> {
        let dataframe = session.dataframe(sql).await?;
        Ok(Self { session, dataframe })
    }

    pub(super) fn schema(&self) -> SchemaRef {
        SchemaRef::clone(self.dataframe.schema().inner())
    }

    pub(super) fn into_parts(self) -> (AdHocSession, DataFrame) {
        (self.session, self.dataframe)
    }
}

struct Entry {
    org: String,
    sql: String,
    planned_at: Instant,
    planned: PlannedStatement,
}

/// Statements planned by `schema_of` that a `stream` for the same org and SQL may still take.
/// One use per entry. The key is the org and the statement, which is what a Flight ticket
/// encodes, so a ticket from one org never reaches another org's entry. Authorization is not
/// cached here: every call still authorizes before it reaches the engine.
#[derive(Default)]
pub(super) struct PlanCache {
    entries: Mutex<VecDeque<Entry>>,
}

impl PlanCache {
    pub(super) fn insert(&self, org: &str, sql: &str, planned: PlannedStatement) {
        let mut entries = self.entries.lock().expect("PlanCache entries");
        drop_expired(&mut entries);
        entries.retain(|entry| !(entry.org == org && entry.sql == sql));
        if entries.len() >= PLAN_CACHE_MAX_ENTRIES {
            entries.pop_front();
        }
        entries.push_back(Entry {
            org: org.to_owned(),
            sql: sql.to_owned(),
            planned_at: Instant::now(),
            planned,
        });
    }

    pub(super) fn take(&self, org: &str, sql: &str) -> Option<PlannedStatement> {
        let mut entries = self.entries.lock().expect("PlanCache entries");
        drop_expired(&mut entries);
        let at = entries
            .iter()
            .position(|entry| entry.org == org && entry.sql == sql)?;
        entries.remove(at).map(|entry| entry.planned)
    }
}

/// Entries are in insertion order, so the expired ones are at the front.
fn drop_expired(entries: &mut VecDeque<Entry>) {
    let now = Instant::now();
    while entries
        .front()
        .is_some_and(|entry| now.duration_since(entry.planned_at) >= PLAN_CACHE_MAX_AGE)
    {
        entries.pop_front();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::serve::OrgSchemas;
    use crate::session::BatchRuntime;

    async fn planned(sql: &str) -> PlannedStatement {
        let runtime = BatchRuntime::new(64 * 1024 * 1024);
        let session = AdHocSession::build(&runtime, OrgSchemas::new()).expect("session");
        PlannedStatement::plan(session, sql).await.expect("plan")
    }

    #[tokio::test]
    async fn plan_once_cache_takes_a_planned_statement_once() {
        let cache = PlanCache::default();
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);

        assert!(cache.take("acme", "SELECT 1").is_some());
        assert!(
            cache.take("acme", "SELECT 1").is_none(),
            "an entry serves one stream"
        );
    }

    #[tokio::test]
    async fn plan_once_cache_misses_a_statement_no_one_planned() {
        let cache = PlanCache::default();
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);

        assert!(cache.take("acme", "SELECT 2").is_none());
    }

    #[tokio::test]
    async fn plan_once_cache_never_serves_another_orgs_entry() {
        let cache = PlanCache::default();
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);

        assert!(cache.take("other", "SELECT 1").is_none());
        assert!(
            cache.take("acme", "SELECT 1").is_some(),
            "the refused take left the owner's entry"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn plan_once_cache_drops_an_entry_past_its_age() {
        let cache = PlanCache::default();
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);
        cache.insert("acme", "SELECT 2", planned("SELECT 2").await);

        tokio::time::advance(PLAN_CACHE_MAX_AGE - Duration::from_millis(1)).await;
        assert!(
            cache.take("acme", "SELECT 1").is_some(),
            "just inside the age"
        );
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(cache.take("acme", "SELECT 2").is_none(), "at the age bound");
    }

    #[tokio::test]
    async fn plan_once_cache_keeps_at_most_the_entry_bound_and_drops_the_oldest() {
        let cache = PlanCache::default();
        for i in 0..=PLAN_CACHE_MAX_ENTRIES {
            let sql = format!("SELECT {i}");
            cache.insert("acme", &sql, planned(&sql).await);
        }

        assert!(
            cache.take("acme", "SELECT 0").is_none(),
            "oldest went first"
        );
        let kept = (1..=PLAN_CACHE_MAX_ENTRIES)
            .filter(|i| cache.take("acme", &format!("SELECT {i}")).is_some())
            .count();
        assert_eq!(kept, PLAN_CACHE_MAX_ENTRIES);
    }

    #[tokio::test]
    async fn plan_once_cache_holds_one_entry_per_statement() {
        let cache = PlanCache::default();
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);
        cache.insert("acme", "SELECT 1", planned("SELECT 1").await);

        assert!(cache.take("acme", "SELECT 1").is_some());
        assert!(cache.take("acme", "SELECT 1").is_none());
    }
}
