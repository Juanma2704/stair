// SPDX-License-Identifier: Apache-2.0
use std::sync::Arc;

use serde_json::{Value, json};
use stair_catalog::{
    DesiredState, Namespace, NamespaceDoc, OrgId, Parallelism, Pipeline, PipelineId, PipelineKind,
    ProvisionPhase, SpecId, TaskSpec, TaskSpecRecord,
};
use stair_org::OrgDocument;

use super::*;

/// One parse table that two Postgres-class sinks export.
const SINKS: &str = r#"{
    "sources": {"cnc": {"type": "kafka", "streams": [{"name": "piece"}]}},
    "stream": {"workflows": [{"name": "parse_cnc", "tables": [{"name":"piece","operation":"parse","from":"cnc_piece","parse_model":{"fields":[{"name":"machine_id","path":"machine_id","ty":"Str"},{"name":"ts","path":"timestamp","ty":"UnixMs"}]},"upsert_constraints":["ts","machine_id"]}]}]},
    "sinks": {
        "warehouse": {"type": "postgresql", "host": "serving.acme.internal", "user": "stair",
            "password": "acme_serving_pw", "database": "acme", "exports": ["piece"]},
        "metrics": {"type": "timescaledb", "host": "metrics.acme.internal", "user": "stair",
            "password": "acme_metrics_pw", "database": "acme", "exports": ["piece"]}
    }
}"#;

#[test]
fn sinks_fixture_sink_config_is_golden() {
    let org = OrgDocument::from_authored(SINKS).expect("authored");
    let input = sink_config("acme", &org)
        .expect("bindings")
        .expect("kafka sinks");
    let got: Value = serde_json::from_str(&input).expect("json");
    let expected = json!({
        "serving": [
            {
                "id": "metrics",
                "bridge": "timescaledb",
                "host": "metrics.acme.internal",
                "port": 5432,
                "user": "stair",
                "password": { "Named": "acme_metrics_pw" },
                "database": "acme",
                "schema": "public",
                "ssl_mode": "disabled",
                "tables": ["piece"]
            },
            {
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.acme.internal",
                "port": 5432,
                "user": "stair",
                "password": { "Named": "acme_serving_pw" },
                "database": "acme",
                "schema": "public",
                "ssl_mode": "disabled",
                "tables": ["piece"]
            }
        ],
        "keys": { "none": null },
        "bindings": { "piece": { "key": ["ts", "machine_id"] } },
        "schema_policy": {
            "auto_add_columns": true,
            "hold_on_breaking": true
        }
    });
    assert_eq!(got, expected);
}

#[test]
fn no_sinks_derives_no_sink_config() {
    let value = json!({
        "sources": {
            "cnc": { "type": "kafka", "streams": [{ "name": "state" }] }
        }
    });
    let org = OrgDocument::from_authored(&value.to_string()).expect("authored");
    assert!(sink_config("acme", &org).expect("bindings").is_none());
}

fn pipeline(org: &str, id: u32, kind: PipelineKind) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new(org),
        kind,
        phase: ProvisionPhase::Ready,
        parallelism: Parallelism::Singleton,
    }
}

fn snap(org: &str, pipelines: &[Pipeline], specs: Vec<TaskSpecRecord>) -> DesiredState {
    let mut doc = NamespaceDoc::default();
    for p in pipelines {
        doc.pipelines.insert(p.pipeline_id, p.clone());
    }
    for s in specs {
        doc.specs.insert(s.spec_id, s);
    }
    DesiredState::from_iter([(Namespace::Org(OrgId::new(org)), Arc::new(doc))])
}

fn dummy_spec(spec_id: u32, pipeline_id: u32) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: spec_id.to_string(),
        body: TaskSpec::OrgStore {
            org: OrgId::new("acme"),
        },
        parallelism: None,
        input: None,
    }
}

#[test]
fn v6_first_apply_resolves_none_bound_run_has_four_ids_existing_reuses() {
    let empty = DesiredState::default();
    assert_eq!(resolve("acme", &empty).expect("first"), None);

    let run = bind_run(6).expect("bind");
    assert_eq!(
        (run.provision, run.batch, run.sink, run.parse),
        (6, 7, 8, 9)
    );

    let acme = snap(
        "acme",
        &[pipeline("acme", 1, PipelineKind::Provision)],
        vec![],
    );
    assert_eq!(resolve("other", &acme).expect("other org"), None);

    let reuse = resolve("acme", &acme).expect("reuse").expect("existing");
    assert_eq!((reuse.provision, reuse.batch, reuse.sink), (1, 2, 3));
}

#[test]
fn v18_bind_run_above_u32_block_is_pipeline_too_large() {
    assert_eq!(
        bind_run(42_949_668),
        Err(IdError::PipelineTooLarge(42_949_672))
    );
    let run = bind_run(42_949_667).expect("the entire cdc block fits");
    let specs = alloc_spec_ids(&DesiredState::default(), u64::from(run.cdc), 100).unwrap();
    assert_eq!(specs.last().copied(), Some(4_294_967_199));
}

#[test]
fn v17_rebase_equals_lowering_at_the_bound_run() {
    let doc = OrgDocument::from_authored(SINKS).expect("authored");
    let at = |base| lower("acme", &doc, bind_run(base).unwrap(), "owner").expect("lower");
    let provisional = at(PROVISIONAL);
    let ids = |l: &super::lower::Lowered| -> Vec<u32> {
        [Some(&l.provision), l.sink.as_ref(), l.parse.as_ref()]
            .into_iter()
            .flatten()
            .flat_map(|a| a.specs.iter().map(|e| e.spec_id))
            .collect()
    };
    assert!(ids(&provisional).iter().all(|id| *id >= 100));

    for base in [1, 6, 1_000] {
        let rebased = rebase(
            provisional.clone(),
            &OrgId::new("acme"),
            bind_run(base).unwrap(),
        );
        assert_eq!(rebased, at(base), "base {base}");
        for apply in [Some(&rebased.provision), rebased.sink.as_ref()]
            .into_iter()
            .flatten()
        {
            let block: Vec<u32> = apply.specs.iter().map(|e| e.spec_id).collect();
            assert!(block.windows(2).all(|w| w[0] < w[1]), "order kept");
        }
    }
}

#[test]
fn v7_batch_id_not_base_plus_one() {
    let state = snap(
        "acme",
        &[
            pipeline("acme", 1, PipelineKind::Provision),
            pipeline("acme", 3, PipelineKind::Batch),
        ],
        vec![],
    );
    let err = resolve("acme", &state).expect_err("wrong batch id");
    assert!(matches!(
        err,
        IdError::UnexpectedId {
            id: 3,
            kind: "batch",
            expected: 2
        }
    ));
}

#[test]
fn v7_parse_id_not_base_plus_three() {
    let state = snap(
        "acme",
        &[
            pipeline("acme", 1, PipelineKind::Provision),
            pipeline("acme", 4, PipelineKind::Parse),
        ],
        vec![],
    );
    assert!(resolve("acme", &state).is_ok());
    let state = snap(
        "acme",
        &[
            pipeline("acme", 1, PipelineKind::Provision),
            pipeline("acme", 3, PipelineKind::Parse),
        ],
        vec![],
    );
    let err = resolve("acme", &state).expect_err("wrong parse id");
    assert!(matches!(
        err,
        IdError::UnexpectedId {
            id: 3,
            kind: "parse",
            expected: 4
        }
    ));
}

#[test]
fn v7_pipeline_id_outside_run_is_failed_precondition() {
    let state = snap(
        "acme",
        &[
            pipeline("acme", 1, PipelineKind::Provision),
            pipeline("acme", 10, PipelineKind::Batch),
        ],
        vec![],
    );
    let err = resolve("acme", &state).expect_err("outside run");
    assert!(matches!(
        err,
        IdError::OutsideRun {
            id: 10,
            base: 1,
            end: 5
        }
    ));
}

#[test]
fn v7_two_provision_pipelines_is_ambiguous() {
    let state = snap(
        "acme",
        &[
            pipeline("acme", 1, PipelineKind::Provision),
            pipeline("acme", 6, PipelineKind::Provision),
        ],
        vec![],
    );
    assert!(matches!(
        resolve("acme", &state),
        Err(IdError::AmbiguousTarget)
    ));
}

#[test]
fn v7_full_spec_block_is_resource_exhausted() {
    let err = alloc_spec_ids(&DesiredState::default(), 1, 101).expect_err("101 > 100");
    assert!(matches!(
        err,
        IdError::BlockFull {
            pipeline_id: 1,
            start: 100,
            end: 199
        }
    ));

    let specs: Vec<_> = (100..=199).map(|id| dummy_spec(id, 1)).collect();
    let state = snap(
        "acme",
        &[pipeline("acme", 1, PipelineKind::Provision)],
        specs,
    );
    let err = alloc_spec_ids(&state, 1, 1).expect_err("block occupied");
    assert!(matches!(
        err,
        IdError::BlockFull {
            pipeline_id: 1,
            start: 100,
            end: 199
        }
    ));
}

#[test]
fn spec_id_base_checks_u32_fit_before_multiply() {
    let too_wide = u64::from(u32::MAX) + 1;
    assert!(matches!(
        alloc_spec_ids(&DesiredState::default(), too_wide, 1),
        Err(IdError::PipelineTooLarge(_))
    ));
    let overflows_multiply = u64::from(u32::MAX / 100) + 1;
    assert!(matches!(
        alloc_spec_ids(&DesiredState::default(), overflows_multiply, 1),
        Err(IdError::PipelineTooLarge(_))
    ));
}

fn pg_sink(exports: &str) -> String {
    format!(r#"{{"sources":{{"s":{{"type":"kafka","streams":[{{"name":"a"}}]}}}},{exports}}}"#)
}

#[test]
fn sink_bindings_parse_columns_and_record_id() {
    let json = pg_sink(
        r#""stream":{"workflows":[{"name":"w","tables":[
            {"name":"orders","operation":"parse","from":"s_a","parse_model":{"fields":[{"name":"id","path":"id","ty":"Str"}]},"upsert_constraints":["id"]},
            {"name":"events","operation":"parse","from":"s_a","parse_model":{"fields":[{"name":"id","path":"id","ty":"Str"}]}}
        ]}]},"sinks":{"warehouse":{"type":"postgresql","host":"h","user":"u","password":"pw","database":"db","exports":["orders","events"]}}"#,
    );
    let org = OrgDocument::from_authored(&json).expect("authored");
    let got = super::lower::sink_bindings(&org).expect("bindings");
    assert_eq!(
        serde_json::to_value(got).expect("json"),
        json!({
            "events": {"key": "record_id"},
            "orders": {"key": ["id"]}
        })
    );
}

#[test]
fn sink_bindings_republish_is_unsupported() {
    let json = pg_sink(
        r#""sinks":{"warehouse":{"type":"postgresql","host":"h","user":"u","password":"pw","database":"db","exports":["s_a"]}}"#,
    );
    let org = OrgDocument::from_authored(&json).expect("authored");
    match super::lower::sink_bindings(&org) {
        Err(LowerError::Unsupported { name }) => assert_eq!(name, "s_a"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn schedule_doc_run_later_is_found_however_a_body_spells_it() {
    let calls = |sql: &str| {
        let document: OrgDocument = serde_json::from_value(json!({"functions": [
            {"name": "f", "returns": "void", "sql": sql}
        ]}))
        .expect("document");
        super::lower::calls_run_later(&document)
    };
    let call = "stair_util.run_later('f', jsonb_build_object(), now())";

    assert!(calls(&format!("SELECT {call}")));
    assert!(calls(&format!("SELECT 1; SELECT {}", call.to_uppercase())));
    assert!(calls(&format!("WITH w AS (SELECT {call}) SELECT 1 FROM w")));
    assert!(calls(
        "SELECT \"stair_util\".run_later('f', jsonb_build_object(), now())"
    ));
    assert!(!calls("SELECT stair_util.fail('stair_util.run_later(')"));
    assert!(!calls("SELECT run_later('f')"));
}
