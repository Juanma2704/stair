// SPDX-License-Identifier: Apache-2.0
//! PostgREST conformance (V36, REST design § 8, `#[ignore]`).
//!
//! The operator starts one Postgres and one PostgREST v12.2.x; the harness starts neither.
//!
//! * `STAIR_CONFORMANCE_PG`: Postgres URL, loaded with `fixtures/conformance.sql`. The Stair
//!   side reads the same variable as its org-database secret.
//! * `STAIR_CONFORMANCE_POSTGREST_URL`: PostgREST base URL (`db-schemas=conf`,
//!   `db-anon-role=conf_anon`, `db-max-rows` equal to the API's `max_rows`, server `TimeZone` UTC).
//!
//! Every case is run on both servers after reseeding the fixture. `PROBE` lines on stdout are the
//! probe report. Cases covered here are the PostgREST-comparable F, S, W, O and E rows (§ 8.4); the
//! Stair-only X rows belong to the router tests and the Stage 1 matrix.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use stair_bridge::SecretSource;
use stair_codec::WriteMode;
use stair_log::MemLog;
use stair_table::{
    AuthMode, Bounds, ColumnDecl, ColumnName, LogFormat, OrgDatabases, OrgId, Page, PgRelation,
    PhysicalTableId, ResolvedTable, SecretRef, TableDirectory, TableError, TableName, TableService,
    TableShape, TableSummary,
};
use stair_table_api::logs::SharedLog;
use stair_table_api::rest::{AppState, stage::Stage as GateStage};
use stair_table_api::{Limits, router};

const PG_ENV: &str = "STAIR_CONFORMANCE_PG";
const POSTGREST_ENV: &str = "STAIR_CONFORMANCE_POSTGREST_URL";
const SEED: &str = include_str!("fixtures/seed.sql");
const SCHEMA_REVISION: u64 = 7;

// ---------------------------------------------------------------- case table

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Stage {
    V1,
    V11,
    Later,
}

#[derive(Clone, Copy, Debug)]
enum Expect {
    Same,
    /// Same status; the Stair `code` is this one and PostgREST's code maps to it (§ 6.2).
    Mapped(&'static str),
    /// `postgrest` is `None` while the case is a probe: the harness fails and prints the answer.
    Diverge {
        postgrest: Option<u16>,
        stair: u16,
        code: &'static str,
        reason: &'static str,
    },
}

struct Case {
    id: &'static str,
    stage: Stage,
    method: &'static str,
    table: &'static str,
    query: String,
    headers: Vec<(&'static str, &'static str)>,
    body: Option<String>,
    expect: Expect,
    ordered: bool,
    extra_seed: &'static str,
}

fn case(
    id: &'static str,
    stage: Stage,
    method: &'static str,
    query: impl Into<String>,
    body: Option<&str>,
) -> Case {
    Case {
        id,
        stage,
        method,
        table: "items",
        query: query.into(),
        headers: Vec::new(),
        body: body.map(str::to_owned),
        expect: Expect::Same,
        ordered: false,
        extra_seed: "",
    }
}

impl Case {
    fn h(mut self, name: &'static str, value: &'static str) -> Self {
        self.headers.push((name, value));
        self
    }
    fn t(mut self, table: &'static str) -> Self {
        self.table = table;
        self
    }
    fn mapped(mut self, code: &'static str) -> Self {
        self.expect = Expect::Mapped(code);
        self
    }
    fn div(
        mut self,
        postgrest: Option<u16>,
        stair: u16,
        code: &'static str,
        reason: &'static str,
    ) -> Self {
        self.expect = Expect::Diverge {
            postgrest,
            stair,
            code,
            reason,
        };
        self
    }
    fn seed(mut self, sql: &'static str) -> Self {
        self.extra_seed = sql;
        self
    }
    fn is_mutation(&self) -> bool {
        matches!(self.method, "POST" | "PATCH" | "DELETE" | "PUT")
    }
}

const REP: (&str, &str) = ("prefer", "return=representation");
const OBJ: (&str, &str) = ("accept", "application/vnd.pgrst.object+json");
const MERGE: (&str, &str) = ("prefer", "resolution=merge-duplicates");
const MERGE_REP: (&str, &str) = (
    "prefer",
    "resolution=merge-duplicates, return=representation",
);

fn rep(c: Case) -> Case {
    c.h(REP.0, REP.1)
}

fn get(id: &'static str, stage: Stage, query: &str) -> Case {
    let mut c = case(id, stage, "GET", query, None);
    c.ordered = query.contains("order=");
    c
}

fn alias64_query() -> String {
    format!("select={}:id", "a".repeat(64))
}

const NOT_AVAILABLE: &str = "R17 § 9 excluded feature";

#[rustfmt::skip]
fn cases() -> Vec<Case> {
    use Stage::{Later as L, V1, V11 as V};
    let mut v = vec![
        // Filters (F)
        get("F1", V1, "id=eq.1"),
        get("F2", V1, "id=neq.1&order=id"),
        get("F3", V1, "qty=gt.2&qty=lte.5&order=id"),
        get("F4", V1, "price=gte.1.5&price=lt.3&order=id"),
        get("F5", V1, "id=in.(1,3,5)&order=id"),
        get("F6", V1, "id=in.()"),
        get("F7", V1, "qty=is.null&order=id"),
        get("F8", V1, "active=is.true&order=id"),
        get("F9", V1, "active=is.false&order=id"),
        get("F10", V, "name=like.*pp*&order=id"),
        get("F11", V1, "name=ilike.a*&order=id"),
        get("F12", V, "qty=not.is.null&order=id"),
        get("F13", V, "id=not.in.(1,2)&order=id"),
        get("F14", V1, "or=(qty.lt.2,qty.gt.5)&order=id"),
        get("F15", V, "and=(id.gt.1,or(name.eq.x,not.and(qty.is.null,active.is.true)))&order=id"),
        get("F16", V, "not.or=(id.eq.1,id.eq.2)&order=id"),
        get("F17", V1, r#"name=in.("a,b","c\"d")&order=id"#),
        get("F18", V1, r#"or=(name.eq."x.y",name.eq."a,b")&order=id"#),
        get("F19", V1, "name=eq.a%2Cb"),
        get("F19/b", V1, "name=eq.x+y"),
        get("F20", V1, "created=gte.2026-01-01T00:00:00Z&order=id"),
        get("F21", V1, "id=eq.abc").mapped("invalid_filter"),
        get("F22", V1, "nope=eq.1").mapped("invalid_filter"),
        get("F23", V1, "id=foo.1").mapped("invalid_filter"),
        get("F24", V1, "or=(id.eq.1,or(id.eq.2,or(id.eq.3,or(id.eq.4))))")
            .div(Some(200), 400, "invalid_filter", "R17 § 2 depth limit"),
        get("F25", V, "qty=like.1*").div(Some(404), 400, "invalid_filter", "like on bigint"),
        get("F26", V1, r#"name=eq."x""#),
        get("F27", L, "name=match.^a").div(Some(200), 501, "not_supported", NOT_AVAILABLE),
        get("F28", V1, "or=(name.eq.x.y,name.eq.a:b)&order=id"),
        get("F29", V1, r#"name=in.("a"b,c)"#),
        get("F30", V1, "foo").div(Some(200), 400, "invalid_filter", "pair without `=`"),
        get("F31", V1, "select=id&select=name").div(Some(200), 400, "invalid_filter", "repeated select"),
        get("F31b", V1, "order=id&order=name").div(Some(200), 400, "invalid_filter", "repeated order"),
        get("F31c", V1, "limit=1&limit=2").div(Some(200), 400, "invalid_filter", "repeated limit"),
        get("F31d", V1, "offset=1&offset=2").div(Some(200), 400, "invalid_filter", "repeated offset"),
        case("F31e", V1, "POST", "on_conflict=id&on_conflict=id", Some(r#"{"id":10}"#))
            .div(Some(201), 400, "invalid_filter", "repeated on_conflict"),
        get("F32", V1, "or=(id.eq.1)x").div(Some(200), 400, "invalid_filter", "trailing text"),
        get("F33", V1, "qty=is.NULL&order=id"),
        get("F34", V1, "qty=is.not_null").mapped("invalid_filter"),
        get("F35", V1, "id=gtt.1").mapped("invalid_filter"),
        get("F36", L, "columns=id").div(Some(200), 501, "not_supported", NOT_AVAILABLE),
        get("F37", L, "qty=is.unknown").div(Some(400), 501, "not_supported", NOT_AVAILABLE),
        get("F38", V1, "selct=id").mapped("invalid_filter"),
        get("F39", V1, "or=(id.eq.1,id.eq.2)&or=(qty.is.null,qty.gt.5)&order=id"),
        // Select, order, paging (S)
        get("S1", V1, "select=id,name&order=id"),
        get("S2", V1, "select=id,label:name&order=id"),
        get("S3", V1, "select=*&order=id"),
        get("S4", V1, "order=qty.desc.nullslast,id"),
        get("S5", V1, "order=qty.nullsfirst,id"),
        get("S6", V1, "limit=2&offset=1&order=id"),
        get("S7", V, "order=id").h("range", "0-1"),
        get("S8", V, "order=id").h("range", "2-"),
        get("S9", V, "order=id").h("range", "0-1").h("prefer", "count=exact"),
        get("S10", V, "id=eq.999").h("prefer", "count=exact"),
        case("S11", V, "HEAD", "", None).h("prefer", "count=exact"),
        get("S12", V1, "order=id").seed("INSERT INTO conf.items (id) SELECT g FROM generate_series(100, 1100) g;"),
        get("S13", V, "offset=10").h("prefer", "count=exact")
            .div(Some(416), 400, "invalid_filter", "DC-RD1"),
        get("S14", V1, "limit=0"),
        get("S15", V1, "limit=-1").div(Some(416), 400, "invalid_filter", "R17 § 3 bad limit"),
        get("S16", V, "limit=2&offset=1&order=id").h("range", "0-3"),
        get("S17", L, "select=id::text").div(Some(200), 501, "not_supported", NOT_AVAILABLE),
        get("S18", L, "select=id,other(*)").div(Some(400), 501, "not_supported", NOT_AVAILABLE),
        get("S19", V1, &alias64_query()).div(Some(200), 400, "invalid_filter", "alias over 63 bytes"),
        get("S20", V1, "offset=9223372036854775808").mapped("invalid_filter"),
        get("S21", V1, "limit=abc").div(Some(200), 400, "invalid_filter", "bad limit"),
        case("S22", V, "HEAD", "order=id", None).h("range", "0-1"),
        get("S23", V1, "select=").div(Some(200), 400, "invalid_filter", "P-15"),
        get("S24", V1, "select=id:").mapped("invalid_filter"),
        get("S25", V1, "offset=-1").div(Some(200), 400, "invalid_filter", "P-16"),
        // Writes and Prefer (W)
        case("W1", V1, "POST", "", Some(r#"{"id":10,"name":"kiwi"}"#)),
        rep(case("W2", V1, "POST", "", Some(r#"[{"id":10,"name":"kiwi"},{"id":11,"name":"lime"}]"#))),
        rep(case("W3", V1, "POST", "select=id", Some(r#"{"id":10,"name":"kiwi"}"#))),
        case("W4", V1, "POST", "", Some(r#"[{"id":1,"name":"apple2"},{"id":10,"name":"kiwi"}]"#)).h(MERGE_REP.0, MERGE_REP.1),
        case("W4b", V1, "POST", "", Some(r#"[{"id":1,"name":"apple2"}]"#)).h(MERGE.0, MERGE.1),
        case("W4c", V1, "POST", "", Some(r#"{"id":1}"#)).h(MERGE_REP.0, MERGE_REP.1),
        case("W5", V1, "POST", "on_conflict=id", Some(r#"[{"id":1,"name":"apple2"},{"id":10,"name":"kiwi"}]"#)).h(MERGE_REP.0, MERGE_REP.1),
        case("W6", V, "POST", "", Some(r#"{"id":1,"name":"dup"}"#)).h("prefer", "resolution=ignore-duplicates, return=representation"),
        case("W7", V1, "POST", "", Some(r#"{"id":1,"name":"dup"}"#)).mapped("key_exists"),
        case("W8", V1, "POST", "", Some(r#"[{"id":10,"name":"a"},{"id":11,"qty":1}]"#)).mapped("invalid_record"),
        case("W9", V1, "POST", "", Some(r#"{"id":10,"nope":1}"#)).mapped("invalid_record"),
        case("W10", V1, "POST", "", Some(r#"{"id":null}"#)).mapped("invalid_record"),
        case("W11", V1, "PATCH", "id=eq.1", Some(r#"{"qty":9}"#)),
        rep(case("W12", V1, "PATCH", "qty=is.null", Some(r#"{"qty":0}"#))),
        rep(case("W13", V1, "PATCH", "id=eq.999", Some(r#"{"qty":0}"#))),
        rep(case("W14", V1, "DELETE", "id=in.(1,2)", None)),
        case("W15", V1, "DELETE", "id=eq.3", None).h("prefer", "return=minimal"),
        case("W16", V1, "PATCH", "id=eq.1", Some("{}")).h("prefer", "return=minimal"),
        rep(case("W16/rep", V1, "PATCH", "id=eq.1", Some("{}"))),
        case("W17", V1, "POST", "", Some(r#"{"id":"#)).mapped("invalid_record"),
        case("W18", L, "POST", "", Some("<a/>")).h("content-type", "text/xml").div(Some(400), 501, "not_supported", NOT_AVAILABLE),
        case("W19", V, "POST", "", Some(r#"{"id":10,"name":"kiwi"}"#)).h("prefer", "return=representation, count=exact"),
        case("W19b", V1, "POST", "", Some(r#"{"id":1,"name":"m"}"#)).h(MERGE_REP.0, MERGE_REP.1),
        get("W20", V1, "").h("prefer", "foo=bar").div(Some(200), 400, "invalid_filter", "R17 § 2.5 unknown Prefer item"),
        get("W21", L, "").h("prefer", "count=planned").div(Some(206), 501, "not_supported", NOT_AVAILABLE),
        case("W22", L, "POST", "on_conflict=a", Some(r#"{"a":3,"b":"z"}"#)).t("pairs").h(MERGE.0, MERGE.1).div(Some(400), 501, "not_supported", NOT_AVAILABLE),
        case("W23", L, "PATCH", "id=eq.1&limit=1&order=id", Some(r#"{"qty":1}"#)).div(Some(204), 501, "not_supported", NOT_AVAILABLE),
        case("W24", V1, "POST", "", Some(r#"[{"id":1,"name":"a"},{"id":1,"name":"b"}]"#)).h(MERGE.0, MERGE.1).div(Some(500), 400, "invalid_record", "21000 in one request"),
        case("W25", V, "PATCH", "id=in.(1,2)", Some(r#"{"qty":0}"#)).h("prefer", "count=exact"),
        case("W26", V1, "POST", "", Some(r#"{"id":2,"name":"x"}"#)).t("nokey").h(MERGE.0, MERGE.1).div(Some(201), 501, "not_supported", "42P10 key without unique index"),
        get("W27", V1, "").h("prefer", "count=exct").div(Some(200), 400, "invalid_filter", "R17 § 2.5 unknown Prefer item"),
        get("W27/b", V1, "").h("prefer", "return=repr").div(Some(200), 400, "invalid_filter", "R17 § 2.5 unknown Prefer item"),
        case("W28", L, "POST", "", Some(r#"{"id":10,"name":"k"}"#)).h("prefer", "tx=rollback").div(Some(201), 501, "not_supported", NOT_AVAILABLE),
        case("W29", V1, "POST", "", Some(r#"{"id":3,"email":"a@x"}"#)).t("uniq").mapped("conflict"),
        case("W30", V1, "POST", "", Some(r#"{"id":2,"parent":99}"#)).t("child").mapped("conflict"),
        case("W31", V1, "DELETE", "id=eq.1", None).t("uniq").mapped("conflict"),
        // Single object (O): all [v1.1]
        get("O1", V, "id=eq.1").h(OBJ.0, OBJ.1),
        get("O2", V, "id=eq.999").h(OBJ.0, OBJ.1),
        get("O3", V, "id=in.(1,2)").h(OBJ.0, OBJ.1),
        rep(case("O4", V, "POST", "", Some(r#"{"id":10,"name":"kiwi"}"#))).h(OBJ.0, OBJ.1),
        rep(case("O5", V, "PATCH", "id=in.(1,2)", Some(r#"{"qty":0}"#))).h(OBJ.0, OBJ.1),
        case("O6", V, "DELETE", "id=in.(1,2)", None).h("prefer", "return=minimal").h(OBJ.0, OBJ.1),
        case("O7", V, "PATCH", "id=eq.1", Some("{}")).h(OBJ.0, OBJ.1),
        // Errors and methods (E)
        get("E1", V1, "").t("nope").mapped("not_found"),
        case("E2", L, "PUT", "id=eq.1", Some(r#"{"id":1,"name":"p"}"#)).div(Some(204), 501, "not_supported", NOT_AVAILABLE),
        get("E3", L, "").h("accept", "text/csv").div(Some(200), 501, "not_supported", NOT_AVAILABLE),
        get("E4", L, "").h("accept", "application/xml").div(Some(406), 501, "not_supported", NOT_AVAILABLE),
        case("E5", L, "OPTIONS", "", None).div(Some(200), 501, "not_supported", NOT_AVAILABLE),
        case("E6", V1, "PATCH", "", Some(r#"{"name":"z"}"#)).t("scratch").div(Some(204), 400, "invalid_filter", "R17 § 4 filterless PATCH"),
        case("E7", V1, "DELETE", "", None).t("scratch").div(Some(204), 400, "invalid_filter", "R17 § 4 filterless DELETE"),
        case("E8", L, "TRACE", "", None).div(Some(405), 501, "not_supported", NOT_AVAILABLE),
    ];
    for c in &mut v {
        if c.table == "items" && c.query.contains("order=") {
            c.ordered = true;
        }
    }
    v
}

/// § 8.4 stage map for the PostgREST-comparable rows; the table above must cover it exactly.
fn expected_ids() -> BTreeSet<String> {
    fn r(prefix: &str, from: u32, to: u32) -> Vec<String> {
        (from..=to).map(|n| format!("{prefix}{n}")).collect()
    }
    let mut ids: Vec<String> = Vec::new();
    ids.extend(r("F", 1, 39).into_iter().filter(|id| id != "F31"));
    ids.extend(["F31", "F31b", "F31c", "F31d", "F31e"].map(String::from));
    ids.extend(r("S", 1, 25));
    ids.extend(r("W", 1, 31));
    ids.extend(["W4b", "W4c", "W19b"].map(String::from));
    ids.extend(r("O", 1, 7));
    ids.extend(r("E", 1, 8));
    ids.into_iter().collect()
}

#[test]
fn the_case_table_covers_the_stage_map_once() {
    let all = cases();
    let mut seen = BTreeSet::new();
    for c in &all {
        assert!(seen.insert(c.id), "duplicate case {}", c.id);
    }
    // `/` marks a variant request of the same case row (F19/b, W16/rep, W27/b).
    let covered: BTreeSet<String> = all
        .iter()
        .map(|c| c.id.split('/').next().unwrap_or(c.id).to_owned())
        .collect();
    assert_eq!(
        covered
            .symmetric_difference(&expected_ids())
            .collect::<Vec<_>>(),
        Vec::<&String>::new()
    );
}

// ---------------------------------------------------------------- json

/// JSON that keeps object key order, so key order is compared (§ 8.3).
#[derive(PartialEq, Eq, Debug)]
enum J {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<J>),
    Obj(Vec<(String, J)>),
}

impl<'de> Deserialize<'de> for J {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = J;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("json")
            }
            fn visit_unit<E>(self) -> Result<J, E> {
                Ok(J::Null)
            }
            fn visit_bool<E>(self, v: bool) -> Result<J, E> {
                Ok(J::Bool(v))
            }
            fn visit_i64<E>(self, v: i64) -> Result<J, E> {
                Ok(J::Num(v.to_string()))
            }
            fn visit_u64<E>(self, v: u64) -> Result<J, E> {
                Ok(J::Num(v.to_string()))
            }
            fn visit_f64<E>(self, v: f64) -> Result<J, E> {
                Ok(J::Num(v.to_string()))
            }
            fn visit_str<E>(self, v: &str) -> Result<J, E> {
                Ok(J::Str(v.to_owned()))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<J, A::Error> {
                let mut out = Vec::new();
                while let Some(item) = a.next_element()? {
                    out.push(item);
                }
                Ok(J::Arr(out))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<J, A::Error> {
                let mut out = Vec::new();
                while let Some(entry) = a.next_entry()? {
                    out.push(entry);
                }
                Ok(J::Obj(out))
            }
        }
        d.deserialize_any(V)
    }
}

fn parse(body: &str) -> Result<J, String> {
    serde_json::from_str(body).map_err(|e| format!("not json ({e}): {body:.80}"))
}

fn sorted(j: J) -> J {
    match j {
        J::Arr(mut items) => {
            items.sort_by_key(|i| format!("{i:?}"));
            J::Arr(items)
        }
        other => other,
    }
}

fn find_key<'a>(j: &'a J, key: &str) -> Option<&'a J> {
    match j {
        J::Obj(entries) => entries
            .iter()
            .find_map(|(k, v)| if k == key { Some(v) } else { find_key(v, key) }),
        J::Arr(items) => items.iter().find_map(|i| find_key(i, key)),
        _ => None,
    }
}

// ---------------------------------------------------------------- Stair side

struct Directory;

#[async_trait]
impl TableDirectory for Directory {
    async fn resolve(&self, org: &OrgId, name: &TableName) -> Result<ResolvedTable, TableError> {
        let (columns, key): (&[(&str, &str, bool)], &[&str]) = match name.as_str() {
            "items" => (
                &[
                    ("id", "bigint", false),
                    ("name", "varchar", true),
                    ("qty", "bigint", true),
                    ("price", "double precision", true),
                    ("active", "boolean", true),
                    ("created", "timestamptz", true),
                ],
                &["id"],
            ),
            "pairs" => (
                &[
                    ("a", "bigint", false),
                    ("b", "varchar", false),
                    ("val", "varchar", true),
                ],
                &["a", "b"],
            ),
            "scratch" => (
                &[("id", "bigint", false), ("name", "varchar", true)],
                &["id"],
            ),
            "nokey" => (
                &[("id", "bigint", false), ("name", "varchar", true)],
                &["id"],
            ),
            "uniq" => (
                &[("id", "bigint", false), ("email", "varchar", true)],
                &["id"],
            ),
            "child" => (
                &[("id", "bigint", false), ("parent", "bigint", true)],
                &["id"],
            ),
            _ => return Err(TableError::NotFound),
        };
        Ok(ResolvedTable {
            engine_owned: false,
            org: org.clone(),
            name: name.clone(),
            physical: PhysicalTableId::new("conf"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: SCHEMA_REVISION,
            columns: columns
                .iter()
                .map(|(n, t, nullable)| ColumnDecl {
                    name: ColumnName::new(*n),
                    data_type: (*t).to_owned(),
                    nullable: *nullable,
                    column_id: 0,
                })
                .collect(),
            key: key.iter().map(|k| ColumnName::new(*k)).collect(),
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "conf".into(),
                    table: name.as_str().into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new(PG_ENV),
            kafka_secret_ref: None,
        })
    }

    async fn list(&self, _: &OrgId, _: Page) -> Result<Vec<TableSummary>, TableError> {
        Ok(Vec::new())
    }
}

async fn serve_stair() -> String {
    let service = TableService::new(
        Arc::new(Directory),
        Arc::new(SharedLog::new(Arc::new(MemLog::new(1)), LogFormat::MEM_1)),
        Arc::new(OrgDatabases::new(SecretSource::from_env(), AuthMode::Off)),
        None,
        Bounds::default(),
        std::time::Duration::from_secs(1),
    );
    let state = AppState {
        service: Arc::new(service),
        limits: Arc::new(Limits::default()),
        stage: GateStage::V1,
        auth_mode: AuthMode::Off,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, router(state)).await.expect("serve");
    });
    format!("http://{addr}/v1/orgs/acme/tables")
}

// ---------------------------------------------------------------- harness

struct Obs {
    status: u16,
    content_type: Option<String>,
    applied: Option<String>,
    body: String,
    state: String,
}

impl Obs {
    fn code(&self) -> Option<String> {
        match parse(&self.body) {
            Ok(J::Obj(entries)) => entries
                .into_iter()
                .find_map(|(k, v)| match (k.as_str(), v) {
                    ("code", J::Str(s)) => Some(s),
                    _ => None,
                }),
            _ => None,
        }
    }
}

struct Harness {
    http: reqwest::Client,
    db: tokio_postgres::Client,
    stair: String,
    postgrest: String,
}

fn media(value: &str) -> String {
    value.to_ascii_lowercase().replace(' ', "")
}

/// PostgREST codes that map to each Stair code (§ 6.2).
fn mapped_from(code: &str) -> &'static [&'static str] {
    match code {
        "invalid_filter" => &["PGRST100", "42703", "22P02", "22003", "PGRST200"],
        "invalid_record" => &["PGRST102", "PGRST204", "23502", "23514", "22001", "22P02"],
        "key_exists" => &["23505"],
        "conflict" => &["23505", "23503"],
        "not_found" => &["PGRST205", "42P01"],
        _ => &[],
    }
}

impl Harness {
    async fn connect() -> Self {
        let url = std::env::var(PG_ENV).unwrap_or_else(|_| {
            panic!("set {PG_ENV} (Postgres URL loaded with fixtures/conformance.sql)")
        });
        let postgrest = std::env::var(POSTGREST_ENV)
            .unwrap_or_else(|_| panic!("set {POSTGREST_ENV} (PostgREST v12.2.x base URL)"));
        let (db, conn) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
            .await
            .expect("postgres");
        tokio::spawn(conn);
        Self {
            http: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .expect("client"),
            db,
            stair: serve_stair().await,
            postgrest: postgrest.trim_end_matches('/').to_owned(),
        }
    }

    async fn reseed(&self, extra: &str) {
        self.db.batch_execute(SEED).await.expect("seed");
        if !extra.is_empty() {
            self.db.batch_execute(extra).await.expect("extra seed");
        }
    }

    async fn state(&self, table: &str) -> String {
        let exists = self
            .db
            .query_one(
                "SELECT to_regclass($1) IS NOT NULL",
                &[&format!("conf.{table}")],
            )
            .await
            .expect("regclass")
            .get::<_, bool>(0);
        if !exists {
            return String::new();
        }
        let sql = format!(
            "SELECT coalesce(json_agg(t ORDER BY t::text), '[]'::json)::text FROM conf.{table} t"
        );
        let rows = self.db.simple_query(&sql).await.expect("state");
        rows.iter()
            .find_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => r.get(0).map(str::to_owned),
                _ => None,
            })
            .expect("state row")
    }

    async fn run(&self, c: &Case, base: &str, stair: bool) -> Obs {
        self.reseed(c.extra_seed).await;
        let target = if c.query.is_empty() {
            format!("{base}/{}", c.table)
        } else {
            format!("{base}/{}?{}", c.table, c.query)
        };
        let method = reqwest::Method::from_bytes(c.method.as_bytes()).expect("method");
        let mut request = self.http.request(method, &target);
        for (name, value) in &c.headers {
            request = request.header(*name, *value);
        }
        if let Some(body) = &c.body {
            if !c.headers.iter().any(|(n, _)| *n == "content-type") {
                request = request.header("content-type", "application/json");
            }
            request = request.body(body.clone());
        }
        let response = request.send().await.unwrap_or_else(|e| {
            panic!(
                "{} {} ({}): {e}",
                c.id,
                target,
                if stair { "stair" } else { "postgrest" }
            )
        });
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let status = response.status().as_u16();
        let content_type = header("content-type").map(|v| media(&v));
        let applied = header("preference-applied");
        let body = response.text().await.expect("body");
        let state = self.state(c.table).await;
        Obs {
            status,
            content_type,
            applied,
            body,
            state,
        }
    }

    async fn check(&self, c: &Case, baseline: &str, report: &mut String) -> Vec<String> {
        let mut fails = Vec::new();
        let mut fail = |msg: String| fails.push(format!("{}: {msg}", c.id));
        let stair = self.run(c, &self.stair, true).await;
        let pg_obs = if c.stage == Stage::V11 {
            None
        } else {
            Some(self.run(c, &self.postgrest, false).await)
        };
        let _ = writeln!(
            report,
            "PROBE {} | {:?} | postgrest {} {} | stair {} {} | {}",
            c.id,
            c.stage,
            pg_obs.as_ref().map_or(0, |o| o.status),
            pg_obs.as_ref().and_then(Obs::code).unwrap_or_default(),
            stair.status,
            stair.code().unwrap_or_default(),
            match c.expect {
                Expect::Diverge { reason, .. } => reason,
                _ => "",
            }
        );
        if c.is_mutation() && stair.status >= 300 && stair.state != baseline_for(c, baseline) {
            fail("Stair refused but the table changed".into());
        }
        if c.id == "S12" {
            self.check_truncation(&stair, &mut fail).await;
        }
        match (c.stage, c.expect) {
            (Stage::V11, _) => {
                if stair.status != 501
                    || (c.method != "HEAD" && stair.code().as_deref() != Some("not_supported"))
                {
                    fail(format!(
                        "v1.1 twin: expected 501 not_supported, got {} {:?}",
                        stair.status,
                        stair.code()
                    ));
                }
                if c.is_mutation() && stair.state != baseline_for(c, baseline) {
                    fail("v1.1 twin changed the table".into());
                }
            }
            (
                _,
                Expect::Diverge {
                    postgrest,
                    stair: want,
                    code,
                    ..
                },
            ) => {
                let pg = pg_obs.as_ref().expect("pg");
                match postgrest {
                    Some(status) if status != pg.status => {
                        fail(format!(
                            "PostgREST answered {} (case says {status})",
                            pg.status
                        ));
                    }
                    None => fail(format!(
                        "probe unresolved: PostgREST answered {} {:?}",
                        pg.status,
                        pg.code()
                    )),
                    Some(_) => {}
                }
                if stair.status != want
                    || (!code.is_empty() && stair.code().as_deref() != Some(code))
                {
                    fail(format!(
                        "Stair answered {} {:?}, case says {want} {code}",
                        stair.status,
                        stair.code()
                    ));
                }
            }
            (_, Expect::Mapped(code)) => {
                let pg = pg_obs.as_ref().expect("pg");
                if pg.status != stair.status {
                    fail(format!(
                        "status postgrest {} stair {}",
                        pg.status, stair.status
                    ));
                }
                if stair.code().as_deref() != Some(code) {
                    fail(format!("Stair code {:?}, expected {code}", stair.code()));
                }
                let pg_code = pg.code().unwrap_or_default();
                if !mapped_from(code).contains(&pg_code.as_str()) {
                    fail(format!(
                        "PostgREST code {pg_code} does not map to {code} (§ 6.2)"
                    ));
                }
                if pg.content_type != stair.content_type {
                    fail(format!(
                        "content-type {:?} vs {:?}",
                        pg.content_type, stair.content_type
                    ));
                }
                if pg.state != stair.state {
                    fail("table state differs".into());
                }
            }
            (_, Expect::Same) => {
                let pg = pg_obs.as_ref().expect("pg");
                if pg.status != stair.status {
                    fail(format!(
                        "status postgrest {} stair {} ({:?})",
                        pg.status,
                        stair.status,
                        stair.code()
                    ));
                }
                if pg.applied != stair.applied {
                    fail(format!(
                        "Preference-Applied {:?} vs {:?}",
                        pg.applied, stair.applied
                    ));
                }
                if pg.content_type != stair.content_type {
                    fail(format!(
                        "content-type {:?} vs {:?}",
                        pg.content_type, stair.content_type
                    ));
                }
                if pg.state != stair.state {
                    fail("table state differs".into());
                }
                compare_bodies(c, &pg.body, &stair.body, &mut fail);
            }
        }
        fails
    }

    async fn check_truncation(&self, stair: &Obs, fail: &mut impl FnMut(String)) {
        let max_rows = Bounds::default().max_rows as usize;
        match parse(&stair.body) {
            Ok(J::Arr(rows)) if rows.len() == max_rows => {}
            other => fail(format!(
                "S12: expected {max_rows} rows, got {:?}",
                other.map(|j| matches!(j, J::Arr(_)))
            )),
        }
        let described = self
            .http
            .get(format!("{}/items/describe", self.stair))
            .send()
            .await
            .expect("describe")
            .text()
            .await
            .expect("describe body");
        let reported = parse(&described)
            .ok()
            .and_then(|j| find_key(&j, "max_rows").map(|v| format!("{v:?}")));
        if reported != Some(format!("{:?}", J::Num(max_rows.to_string()))) {
            fail(format!("S12: describe max_rows is {reported:?}"));
        }
    }
}

/// The state a refused or deferred request must leave: the seed (plus the case's extra seed).
fn baseline_for(c: &Case, baseline: &str) -> String {
    // The extra seed only feeds reads, so the shared baseline holds for every mutation.
    let _ = c;
    baseline.to_owned()
}

fn compare_bodies(c: &Case, pg: &str, stair: &str, fail: &mut impl FnMut(String)) {
    if pg.is_empty() || stair.is_empty() {
        if pg != stair {
            fail(format!("body: postgrest {pg:.60?} stair {stair:.60?}"));
        }
        return;
    }
    let (a, b) = match (parse(pg), parse(stair)) {
        (Ok(a), Ok(b)) => (a, b),
        (a, b) => return fail(format!("body parse: {:?} / {:?}", a.err(), b.err())),
    };
    let equal = if c.ordered {
        a == b
    } else {
        sorted(a) == sorted(b)
    };
    if !equal {
        fail(format!(
            "body differs: postgrest {pg:.200} stair {stair:.200}"
        ));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs operator-provided Postgres and PostgREST v12.2.x (V36)"]
async fn postgrest_conformance() {
    let harness = Harness::connect().await;
    harness.reseed("").await;
    let mut baselines = std::collections::HashMap::new();
    let mut report = String::new();
    let mut fails = Vec::new();
    for c in cases() {
        let baseline = match baselines.get(c.table) {
            Some(b) => String::clone(b),
            None => {
                harness.reseed("").await;
                let b = harness.state(c.table).await;
                baselines.insert(c.table, b.clone());
                b
            }
        };
        fails.extend(harness.check(&c, &baseline, &mut report).await);
    }
    println!("{report}");
    assert!(
        fails.is_empty(),
        "{} failures:\n{}",
        fails.len(),
        fails.join("\n")
    );
}
