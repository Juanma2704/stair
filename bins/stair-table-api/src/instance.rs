// SPDX-License-Identifier: Apache-2.0
//! Which org this installation serves, as the controller's `GetInstanceConfig` says it (P13.7
//! A4-D9), and `GET /v1/instance` (A4-D4). The tenancy never comes from this process's edition
//! or deployment.

use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use futures::future::{BoxFuture, FutureExt};
use serde_json::json;
use stair_control::pb::control::GetInstanceConfigResponse;
use stair_table::{OrgId, TableError};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use crate::auth::class::INSTANCE_PATH;
use crate::auth::{UNAVAILABLE_RETRY_AFTER, classed};
use crate::org_config::{Done, success};

const REFRESH_EVERY: Duration = Duration::from_secs(30);
/// The wait after a failed refresh, so one failure never leaves the view to go stale.
const RETRY_AFTER_FAILURE: Duration = Duration::from_secs(5);
/// With no refresh for this long, the data routes fail closed.
const STALE_AFTER: Duration = Duration::from_secs(60);
/// The most one refresh waits, because an org-config reply waits for it too.
const REFRESH_LIMIT: Duration = Duration::from_secs(5);

type Fetch =
    Box<dyn Fn() -> BoxFuture<'static, Result<GetInstanceConfigResponse, Status>> + Send + Sync>;

struct Seen {
    single_org: bool,
    bound_org: Option<OrgId>,
    over_limit: bool,
    /// When the refresh that brought this started.
    asked_at: Instant,
}

impl Seen {
    fn of(reply: GetInstanceConfigResponse, asked_at: Instant) -> Self {
        Self {
            single_org: reply.single_org,
            bound_org: Some(reply.bound_org)
                .filter(|org| !org.is_empty())
                .map(OrgId::new),
            over_limit: reply.over_limit,
            asked_at,
        }
    }
}

/// The last tenancy a single-org controller reported.
pub struct InstanceView {
    fetch: Fetch,
    seen: RwLock<Seen>,
}

impl InstanceView {
    /// The view over the boot reply; `None` when the controller is not single-org, and then
    /// nothing is checked (A4-D9).
    pub fn of_boot<F, Fut>(boot: GetInstanceConfigResponse, fetch: F) -> Option<Arc<Self>>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<GetInstanceConfigResponse, Status>> + Send + 'static,
    {
        boot.single_org.then(|| {
            Arc::new(Self {
                fetch: Box::new(move || fetch().boxed()),
                seen: RwLock::new(Seen::of(boot, Instant::now())),
            })
        })
    }

    /// Asks the controller again. A failure keeps the last answer, which then ages.
    pub async fn refresh(&self) {
        let asked_at = Instant::now();
        match timeout(REFRESH_LIMIT, (self.fetch)()).await {
            Ok(Ok(reply)) => {
                let mut seen = self.seen.write().unwrap_or_else(PoisonError::into_inner);
                // A slow answer to an older question never replaces a newer one.
                if asked_at >= seen.asked_at {
                    *seen = Seen::of(reply, asked_at);
                }
            }
            Ok(Err(status)) => {
                tracing::warn!(code = ?status.code(), "instance config refresh failed");
            }
            Err(_) => tracing::warn!("instance config refresh timed out"),
        }
    }

    /// Refreshes every 30 s until `shutdown`.
    pub async fn keep_fresh(self: Arc<Self>, shutdown: CancellationToken) {
        let refreshing = async {
            loop {
                self.refresh().await;
                let failed = self.seen().asked_at.elapsed() >= REFRESH_EVERY;
                sleep(if failed {
                    RETRY_AFTER_FAILURE
                } else {
                    REFRESH_EVERY
                })
                .await;
            }
        };
        shutdown.run_until_cancelled(refreshing).await;
    }

    fn seen(&self) -> RwLockReadGuard<'_, Seen> {
        self.seen.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn is_single_org(&self) -> bool {
        self.seen().single_org
    }

    fn bound_org(&self) -> Option<OrgId> {
        self.seen().bound_org.clone()
    }

    /// Whether the installation answers for `org`.
    pub(crate) fn serves(&self, org: &OrgId) -> bool {
        let seen = self.seen();
        !seen.single_org || seen.bound_org.as_ref() == Some(org)
    }

    /// Why no data route answers now, for any org: the view is stale, or the installation
    /// holds more than one org.
    pub(crate) fn data_fault(&self) -> Option<TableError> {
        let seen = self.seen();
        if !seen.single_org {
            None
        } else if seen.asked_at.elapsed() >= STALE_AFTER {
            Some(TableError::Unavailable {
                retry_after: UNAVAILABLE_RETRY_AFTER,
            })
        } else {
            seen.over_limit.then_some(TableError::InstanceOverLimit)
        }
    }
}

/// `GET /v1/instance`: `{"single_org", "org"}`. No view is a multi-org installation.
pub fn routes(view: Option<Arc<InstanceView>>) -> Router {
    classed(Router::new(), INSTANCE_PATH, get(instance)).with_state(view)
}

async fn instance(State(view): State<Option<Arc<InstanceView>>>) -> Response {
    let view = view.filter(|view| view.is_single_org());
    let org = view.as_ref().and_then(|view| view.bound_org());
    let body = json!({"single_org": view.is_some(), "org": org.as_ref().map(OrgId::as_str)});
    success(Done {
        etag: None,
        body: body.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::Notify;

    use super::*;

    fn bound_to(org: &str) -> GetInstanceConfigResponse {
        GetInstanceConfigResponse {
            single_org: true,
            bound_org: org.to_owned(),
            ..Default::default()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn single_org_an_older_refresh_never_replaces_a_newer_one() {
        let release = Arc::new(Notify::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let held = Arc::clone(&release);
        let view = InstanceView::of_boot(bound_to(""), move || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            let held = Arc::clone(&held);
            async move {
                if call == 0 {
                    held.notified().await;
                    return Ok(bound_to("old"));
                }
                Ok(bound_to("new"))
            }
        })
        .expect("single org");

        let newer = async {
            sleep(Duration::from_secs(1)).await;
            view.refresh().await;
            release.notify_one();
        };
        tokio::join!(view.refresh(), newer);

        assert_eq!(view.bound_org(), Some(OrgId::new("new")));
    }
}
