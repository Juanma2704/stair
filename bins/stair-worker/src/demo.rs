// SPDX-License-Identifier: Apache-2.0
//! Opt-in pretend task kind (`STAIR_DEMO_TASKS=1`).
//!
//! Accepts whatever spec blob the controller assigned, prints start / tick /
//! stop, and holds until cancel. No domain crates — the blob is logged as
//! UTF-8, not decoded.

use std::time::Duration;

use async_trait::async_trait;

use crate::task::{
    BuiltTask, CompletionPolicy, InstanceDesc, SpecBytes, SpecError, StopReason, StopReport, Task,
    TaskContext, TaskError, TaskFactory,
};

const TICK: Duration = Duration::from_secs(2);
/// Demo teardown should feel immediate in a terminal.
const DEMO_GRACE: Duration = Duration::from_secs(2);

/// Factory used when [`crate::config::demo_tasks_enabled`] is set.
pub(crate) struct DemoFactory;

impl TaskFactory for DemoFactory {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        Ok(BuiltTask {
            cancel_grace: DEMO_GRACE,
            completion: CompletionPolicy::RunsUntilCancelled,
            task: Box::new(DemoTask {
                org: inst.org.as_str().to_owned(),
                task_id: inst.task_id.get(),
                instance_idx: inst.instance_idx,
                spec: preview(spec),
            }),
        })
    }
}

struct DemoTask {
    org: String,
    task_id: u64,
    instance_idx: u32,
    spec: String,
}

#[async_trait]
impl Task for DemoTask {
    async fn start(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        tracing::info!(
            org = %self.org,
            task_id = self.task_id,
            instance = self.instance_idx,
            scope = ctx.scope_id.get(),
            spec = %self.spec,
            "demo task starting (pretend work)"
        );
        Ok(())
    }

    async fn run(&mut self, ctx: &TaskContext) -> Result<(), TaskError> {
        let mut tick = 0_u64;
        loop {
            tick += 1;
            tracing::info!(
                org = %self.org,
                task_id = self.task_id,
                instance = self.instance_idx,
                scope = ctx.scope_id.get(),
                tick,
                "demo task working"
            );
            tokio::select! {
                biased;
                () = ctx.cancel.cancelled() => return Ok(()),
                () = tokio::time::sleep(TICK) => {}
            }
        }
    }

    async fn stop(&mut self, reason: StopReason) -> Result<StopReport, TaskError> {
        tracing::info!(
            org = %self.org,
            task_id = self.task_id,
            instance = self.instance_idx,
            ?reason,
            "demo task stopping"
        );
        Ok(StopReport::default())
    }
}

fn preview(spec: &[u8]) -> String {
    const MAX: usize = 160;
    let text = std::str::from_utf8(spec).unwrap_or("<non-utf8 spec>");
    if text.len() <= MAX {
        text.to_owned()
    } else {
        format!("{}…", &text[..MAX])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_control::ids::TaskId;

    use crate::task::OrgId;

    fn inst() -> InstanceDesc {
        InstanceDesc {
            task_id: TaskId::new(10, 0),
            instance_idx: 0,
            org: OrgId::new("acme"),
            config_blob: bytes::Bytes::new(),
        }
    }

    #[test]
    fn demo_factory_accepts_a_provision_blob() {
        let built = DemoFactory
            .build(
                &bytes::Bytes::from_static(
                    br#"{"Provision":{"target":{"Schema":{"name":"Staging"}}}}"#,
                ),
                &inst(),
            )
            .expect("demo factory accepts any blob");
        assert_eq!(built.completion, CompletionPolicy::RunsUntilCancelled);
    }

    #[test]
    fn demo_factory_accepts_an_ingest_blob() {
        let built = DemoFactory
            .build(
                &bytes::Bytes::from_static(
                    br#"{"Ingest":{"topic":"t","parser":"message_model","produce_to":"{org}.{event_id}"}}"#,
                ),
                &inst(),
            )
            .expect("demo factory still swaps the whole router");
        assert_eq!(built.completion, CompletionPolicy::RunsUntilCancelled);
    }
}
