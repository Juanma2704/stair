// SPDX-License-Identifier: Apache-2.0
//! Generated prost/tonic types, one module per `.proto` package
//! (PHASE1_P1.1_WIRE_STAIR_CONTROL.md §3). `stair-worker` links all seven
//! regardless of which service it serves or dials — file split is a module
//! boundary, not a linkage boundary (§9.1).

pub mod common {
    tonic::include_proto!("stair.common");
}

pub mod catalog {
    tonic::include_proto!("stair.catalog");
}

pub mod worker {
    tonic::include_proto!("stair.worker");
}

pub mod control {
    tonic::include_proto!("stair.control");
}

pub mod org {
    tonic::include_proto!("stair.org");

    /// `url` holds the login's password, so it is never written out (P13.13 D5).
    impl std::fmt::Debug for DatabaseLoginResponse {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("DatabaseLoginResponse")
                .field("state", &self.state)
                .field("reason", &self.reason)
                .field("lake", &self.lake)
                .field("waiting_rows", &self.waiting_rows)
                .field("refused_rows", &self.refused_rows)
                .finish_non_exhaustive()
        }
    }
}

/// The bytes a deploy record stores for a request or a reply (P13.11 PD4).
pub fn encode_stored<M: prost::Message>(message: &M) -> Vec<u8> {
    message.encode_to_vec()
}

/// Reads what [`encode_stored`] wrote.
///
/// # Errors
///
/// [`prost::DecodeError`] when the bytes are not an `M`.
pub fn decode_stored<M: prost::Message + Default>(bytes: &[u8]) -> Result<M, prost::DecodeError> {
    M::decode(bytes)
}

#[cfg(test)]
mod proto_reservations {
    const CONTROL_PROTO: &str = include_str!("../proto/control.proto");

    /// Text between `message <name> {` and its closing brace in the source.
    fn message_body(name: &str) -> &'static str {
        let after = CONTROL_PROTO
            .split(&format!("message {name} {{"))
            .nth(1)
            .expect("message is declared");
        after.split('}').next().expect("message is closed")
    }

    #[test]
    fn declare_request_reserves_former_fields_one_to_seven_and_names() {
        let body = message_body("DeclareLakehouseTableRequest");
        assert!(body.contains("reserved 1 to 7;"), "{body}");
        for name in [
            "org_id",
            "table",
            "class",
            "time_column",
            "keys",
            "mutability_window_days",
            "archive",
        ] {
            assert!(body.contains(&format!("\"{name}\"")), "{name} not reserved");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::worker::AssignTasks;

    #[test]
    fn assign_tasks_is_importable_and_constructible() {
        let assign = AssignTasks {
            assignment_version: 1,
            scope_id: 7,
            specs: Vec::new(),
            task_ids_to_ack: Vec::new(),
            desired_set: None,
        };

        assert_eq!(assign.assignment_version, 1);
        assert_eq!(assign.scope_id, 7);
    }

    #[test]
    fn org_messages_are_importable_and_constructible() {
        use super::org::{
            ApplyOrgDocumentRequest, ApplyOrgDocumentResponse, DropOrgRequest, DropOrgResponse,
            PipelineOutcome,
        };

        let _apply = ApplyOrgDocumentRequest {
            org_id: "acme".into(),
            document: "{\"stream\":{}}".into(),
            by: "user".into(),
            base_revision: None,
            deploy: false,
            source_destination: false,
            deploy_id: String::new(),
        };

        let outcome = PipelineOutcome {
            pipeline_id: 1,
            revision: 4,
            phase: "provisioning".into(),
            label: "acme provision".into(),
        };
        let response = ApplyOrgDocumentResponse {
            provision: Some(outcome),
            batch: None,
            sink: None,
            declared_tables: vec!["execution".into()],
            tables: Vec::new(),
            revision: String::new(),
            warnings: Vec::new(),
        };
        assert_eq!(response.provision.expect("provision").pipeline_id, 1);

        let _drop = DropOrgRequest {
            org_id: "acme".into(),
            by: "user".into(),
        };
        let dropped = DropOrgResponse {
            dropped_pipeline_ids: vec![1, 2, 3],
        };
        assert_eq!(dropped.dropped_pipeline_ids.len(), 3);
    }

    #[test]
    fn p1313_a_login_reply_never_writes_its_string_out() {
        let reply = super::org::DatabaseLoginResponse {
            state: "ready".into(),
            url: "postgresql://role:p1313Secret@host/db".into(),
            ..Default::default()
        };

        let written = format!("{reply:?} {reply:#?}");

        assert!(written.contains("ready"));
        assert!(!written.contains("p1313Secret"), "{written}");
        assert!(!written.contains("postgresql"), "{written}");
    }

    #[test]
    fn org_absent_outcome_differs_from_a_zero_one() {
        use prost::Message;

        use super::org::{ApplyOrgDocumentResponse, PipelineOutcome};

        let absent = ApplyOrgDocumentResponse {
            provision: None,
            batch: None,
            sink: None,
            declared_tables: Vec::new(),
            tables: Vec::new(),
            revision: String::new(),
            warnings: Vec::new(),
        };
        let zero = ApplyOrgDocumentResponse {
            provision: Some(PipelineOutcome::default()),
            ..absent.clone()
        };

        assert_ne!(absent.encode_to_vec(), zero.encode_to_vec());

        let decoded_absent =
            ApplyOrgDocumentResponse::decode(absent.encode_to_vec().as_slice()).unwrap();
        assert!(decoded_absent.provision.is_none());

        let decoded_zero =
            ApplyOrgDocumentResponse::decode(zero.encode_to_vec().as_slice()).unwrap();
        let outcome = decoded_zero.provision.expect("present");
        assert_eq!(outcome.pipeline_id, 0);
        assert!(outcome.label.is_empty());
    }
}

#[cfg(test)]
mod scope_failure_wire {
    use prost::Message;

    use super::worker::{RetryHint, ScopeFailure};

    /// `ScopeFailure` as encoded when tags 9 and 10 were still fields.
    #[derive(Clone, PartialEq, prost::Message)]
    struct ScopeFailureWithTags9And10 {
        #[prost(uint32, tag = "1")]
        scope_id: u32,
        #[prost(uint64, optional, tag = "2")]
        task_id: Option<u64>,
        #[prost(string, tag = "3")]
        error: String,
        #[prost(int32, tag = "4")]
        score: i32,
        #[prost(string, tag = "5")]
        object_name: String,
        #[prost(string, tag = "6")]
        sqlstate: String,
        #[prost(string, tag = "7")]
        redacted_message: String,
        #[prost(int32, tag = "8")]
        retry_hint: i32,
        #[prost(bool, tag = "9")]
        tag_nine: bool,
        #[prost(message, repeated, tag = "10")]
        tag_ten: Vec<TagTen>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct TagTen {
        #[prost(string, tag = "1")]
        writer: String,
        #[prost(uint32, tag = "2")]
        partition: u32,
        #[prost(int64, tag = "3")]
        stored: i64,
    }

    #[test]
    fn scopefailure_reserved_keeps_fields_1_to_8() {
        let old = ScopeFailureWithTags9And10 {
            scope_id: 7,
            task_id: Some(99),
            error: "relation not found".into(),
            score: 3,
            object_name: "orders".into(),
            sqlstate: "42P01".into(),
            redacted_message: "relation not found".into(),
            retry_hint: RetryHint::Permanent as i32,
            tag_nine: true,
            tag_ten: vec![TagTen {
                writer: "pg.orders".into(),
                partition: 1,
                stored: 4,
            }],
        };
        let decoded = ScopeFailure::decode(old.encode_to_vec().as_slice()).expect("tags 9 and 10");
        assert_eq!(decoded.scope_id, old.scope_id);
        assert_eq!(decoded.task_id, old.task_id);
        assert_eq!(decoded.error, old.error);
        assert_eq!(decoded.score, old.score);
        assert_eq!(decoded.object_name, old.object_name);
        assert_eq!(decoded.sqlstate, old.sqlstate);
        assert_eq!(decoded.redacted_message, old.redacted_message);
        assert_eq!(decoded.retry_hint, old.retry_hint);
    }
}

#[cfg(test)]
mod serving_wire {
    use prost::Message;

    use super::worker::{Completed, Deferred, Serving, Step, TaskProgress, task_progress};

    /// `TaskProgress` as an older peer decodes it: the oneof holds tags 3 to 6 only.
    #[derive(Clone, PartialEq, prost::Message)]
    struct TaskProgressBeforeServing {
        #[prost(uint64, tag = "1")]
        task_id: u64,
        #[prost(uint32, tag = "2")]
        scope_id: u32,
        #[prost(oneof = "before_serving::Progress", tags = "3, 4, 5, 6")]
        progress: Option<before_serving::Progress>,
    }

    mod before_serving {
        use super::{Completed, Deferred, Step};

        #[derive(Clone, PartialEq, prost::Oneof)]
        pub(super) enum Progress {
            #[prost(message, tag = "3")]
            Completed(Completed),
            #[prost(bytes = "vec", tag = "4")]
            Metrics(Vec<u8>),
            #[prost(message, tag = "5")]
            Step(Step),
            #[prost(message, tag = "6")]
            Deferred(Deferred),
        }
    }

    fn progress(variant: task_progress::Progress) -> Vec<u8> {
        TaskProgress {
            task_id: 9,
            scope_id: 7,
            progress: Some(variant),
        }
        .encode_to_vec()
    }

    #[test]
    fn serving_unknown_to_old_schema() {
        let baseline = progress(task_progress::Progress::Completed(Completed {}));
        let old = TaskProgressBeforeServing::decode(baseline.as_slice()).expect("completed");
        assert!(matches!(
            old.progress,
            Some(before_serving::Progress::Completed(_))
        ));

        let bytes = progress(task_progress::Progress::Serving(Serving {}));
        let old = TaskProgressBeforeServing::decode(bytes.as_slice()).expect("field 7");
        assert_eq!((old.task_id, old.scope_id), (9, 7));
        assert!(old.progress.is_none(), "an older peer sees no variant");
    }
}
