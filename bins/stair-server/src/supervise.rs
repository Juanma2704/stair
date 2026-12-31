// SPDX-License-Identifier: Apache-2.0
//! Runs the roles as tasks of one runtime and stops them in reverse start order (P13.7 D3, V38):
//! the Table API first, the worker next, the controller last, so no role loses its upstream
//! while it still serves.

use std::error::Error;
use std::future::Future;

use stair_rt::CancellationToken;
use tokio::task::JoinHandle;
use tracing::Instrument;

type RoleError = Box<dyn Error + Send + Sync>;

struct Role {
    name: &'static str,
    stop: CancellationToken,
    task: JoinHandle<Result<(), RoleError>>,
}

#[derive(Debug, thiserror::Error)]
#[error("a role failed")]
pub(crate) struct RoleFailed;

pub(crate) struct Supervisor {
    /// Cancelled when any role returns, so one role ending takes the others down.
    ended: CancellationToken,
    roles: Vec<Role>,
}

impl Supervisor {
    pub(crate) fn new() -> Self {
        Self {
            ended: CancellationToken::new(),
            roles: Vec::new(),
        }
    }

    /// Spawns `run` with the role's own stop token. Every log line of the task carries
    /// `role=<name>`.
    pub(crate) fn start<Run, Fut, E>(&mut self, name: &'static str, run: Run)
    where
        Run: FnOnce(CancellationToken) -> Fut,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Error + Send + Sync + 'static,
    {
        let stop = CancellationToken::new();
        let running = run(stop.clone());
        let ended = self.ended.clone();
        let task = tokio::spawn(
            async move {
                let outcome = running.await.map_err(RoleError::from);
                ended.cancel();
                outcome
            }
            .instrument(tracing::info_span!("role", role = name)),
        );
        self.roles.push(Role { name, stop, task });
    }

    /// Waits for `shutdown` or for any role to end, then stops and joins the roles in reverse
    /// start order. Every failure is logged; the result only says whether there was one.
    pub(crate) async fn run(self, shutdown: CancellationToken) -> Result<(), RoleFailed> {
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = self.ended.cancelled() => {}
        }
        let mut failed = false;
        for role in self.roles.into_iter().rev() {
            role.stop.cancel();
            let error: Option<RoleError> = match role.task.await {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(error),
                Err(join) => Some(Box::new(join)),
            };
            if let Some(error) = error {
                tracing::error!(role = role.name, error = &*error, "role failed");
                failed = true;
            }
        }
        if failed { Err(RoleFailed) } else { Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;

    type StopLog = Arc<Mutex<Vec<&'static str>>>;

    /// A role that stops `stop_after` after its token is cancelled, then records its name.
    fn start_fake(
        supervisor: &mut Supervisor,
        log: &StopLog,
        name: &'static str,
        stop_after: Duration,
    ) {
        let log = Arc::clone(log);
        supervisor.start(name, move |stop| async move {
            stop.cancelled().await;
            tokio::time::sleep(stop_after).await;
            log.lock().expect("stop log").push(name);
            Ok::<(), Infallible>(())
        });
    }

    /// The controller stops fastest and the Table API slowest, so cancelling every token at once
    /// would record the reverse of the required order.
    fn start_three(supervisor: &mut Supervisor, log: &StopLog) {
        start_fake(supervisor, log, "controller", Duration::ZERO);
        start_fake(supervisor, log, "worker", Duration::from_millis(15));
        start_fake(supervisor, log, "table-api", Duration::from_millis(30));
    }

    #[tokio::test]
    async fn server_stops_table_api_then_worker_then_controller() {
        let log = StopLog::default();
        let mut supervisor = Supervisor::new();
        start_three(&mut supervisor, &log);
        let shutdown = CancellationToken::new();
        shutdown.cancel();

        let outcome = supervisor.run(shutdown).await;

        assert!(outcome.is_ok());
        assert_eq!(
            *log.lock().expect("stop log"),
            ["table-api", "worker", "controller"]
        );
    }

    #[tokio::test]
    async fn server_role_ending_alone_stops_the_others_in_order() {
        let log = StopLog::default();
        let mut supervisor = Supervisor::new();
        start_three(&mut supervisor, &log);
        supervisor.start("extra", |_stop| async {
            Err::<(), _>(std::io::Error::other("listener"))
        });

        let outcome = supervisor.run(CancellationToken::new()).await;

        assert!(outcome.is_err());
        assert_eq!(
            *log.lock().expect("stop log"),
            ["table-api", "worker", "controller"]
        );
    }

    #[tokio::test]
    async fn server_waits_for_a_running_role_until_shutdown() {
        let log = StopLog::default();
        let mut supervisor = Supervisor::new();
        start_three(&mut supervisor, &log);
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(supervisor.run(shutdown.clone()));

        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!run.is_finished(), "roles still serve, so run must wait");
        assert!(log.lock().expect("stop log").is_empty());
        shutdown.cancel();

        assert!(run.await.expect("join").is_ok());
        assert_eq!(log.lock().expect("stop log").len(), 3);
    }
}
