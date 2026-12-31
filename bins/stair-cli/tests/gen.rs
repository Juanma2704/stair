// SPDX-License-Identifier: Apache-2.0
//! `stair gen types` through `run` with a fake `Http` serving a fixed schema (V27). The rendered
//! files must equal the committed ones under `tests/gen/ts` and `tests/gen/py`.

use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use stair_cli::{Console, Http, HttpReply, HttpRequest, Method, run};

/// Every table's `schema_revision`; no generated file may carry it (PD17).
const REVISION: u64 = 987_654_321;

struct Schema {
    seen: RefCell<Vec<HttpRequest>>,
}

impl Http for Schema {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        let at = match r.url.query() {
            Some(query) => format!("{}?{query}", r.url.path()),
            None => r.url.path().to_owned(),
        };
        self.seen.borrow_mut().push(r);
        let (status, body) = match answer(&at) {
            Some(body) => (200, body.to_string()),
            None => (404, json!({"code": "PGRST205", "message": at}).to_string()),
        };
        Ok(HttpReply {
            status,
            etag: None,
            body,
        })
    }
}

struct NoConsole;

impl Console for NoConsole {
    fn confirm(&self, _question: &str) -> Option<bool> {
        None
    }
}

fn column(name: &str, ty: &str, nullable: bool) -> Value {
    json!({"name": name, "type": ty, "nullable": nullable, "key": false, "operators": ["eq"]})
}

fn describe(name: &str, kind: &str, columns: Vec<Value>) -> Value {
    json!({
        "name": name, "kind": kind, "schema_revision": REVISION, "key": [], "warnings": [],
        "columns": columns,
        "operations": {
            "read": {"allowed": true, "select": true, "order": true, "limit": true, "offset": true, "or": false},
            "insert": true, "upsert": {"allowed": true, "on_conflict_required": false},
            "update": true, "delete": true, "representation": true, "idempotency_key": true
        },
        "limits": {"max_rows": 1000, "max_body_rows": 500, "max_in_list": 100}
    })
}

/// The fixed schema: every type-map row, both table kinds, nullable columns, a table with no
/// columns, a non-identifier name, a clashing pair, a table that clashes with a function, every
/// result kind and every argument shape. Lists are paged; the second function page ends at 4.
fn answer(at: &str) -> Option<Value> {
    let table = |name: &str| json!({"name": name, "kind": "table", "schema_revision": REVISION, "warnings": []});
    let reply = match at {
        "/v1/orgs/acme/tables?offset=0" => json!([
            table("orders"),
            table("events"),
            table("2024 Sales-Report"),
            table("order_items")
        ]),
        "/v1/orgs/acme/tables?offset=4" => {
            json!([table("order__items"), table("empty"), table("top_result")])
        }
        "/v1/orgs/acme/tables?offset=7" => json!([]),
        "/v1/orgs/acme/tables/orders/describe" => describe(
            "orders",
            "operational",
            vec![
                column("id", "bigint", false),
                column("qty", "integer", true),
                column("price", "double precision", false),
                column("discount", "double precision", true),
                column("paid", "boolean", false),
                column("at", "timestamp", true),
                column("at_tz", "timestamptz", false),
                column("code", "varchar", false),
                column("note", "text", true),
                column("blob", "bytea", false),
                column("meta", "jsonb", true),
                column("amount", "numeric", true),
            ],
        ),
        "/v1/orgs/acme/tables/events/describe" => describe(
            "events",
            "lake",
            vec![
                column("seq", "bigint", false),
                column("reading", "double precision", false),
                column("backup", "double precision", true),
                column("label", "text", true),
            ],
        ),
        "/v1/orgs/acme/tables/2024%20Sales-Report/describe" => describe(
            "2024 Sales-Report",
            "operational",
            vec![
                column("class", "text", false),
                column("order-id", "integer", false),
                column("say \"hi\"", "text", true),
            ],
        ),
        "/v1/orgs/acme/tables/order_items/describe" => describe(
            "order_items",
            "operational",
            vec![column("sku", "text", false)],
        ),
        "/v1/orgs/acme/tables/order__items/describe" => describe(
            "order__items",
            "operational",
            vec![column("sku", "text", false)],
        ),
        "/v1/orgs/acme/tables/empty/describe" => describe("empty", "lake", Vec::new()),
        "/v1/orgs/acme/tables/top_result/describe" => describe(
            "top_result",
            "operational",
            vec![column("x", "integer", false)],
        ),
        "/v1/orgs/acme/functions?offset=0" => json!([
            {"name": "top", "params": [
                {"name": "customer", "type": "bigint", "has_default": false},
                {"name": "n", "type": "integer", "has_default": true}
             ], "returns": {"kind": "rows", "columns": [
                {"name": "id", "type": "bigint"},
                {"name": "score", "type": "double precision"},
                {"name": "raw", "type": "int8"}
             ]}, "volatility": "stable"},
            {"name": "bump", "params": [], "returns": {"kind": "void"}, "volatility": "volatile"}
        ]),
        "/v1/orgs/acme/functions?offset=2" => json!([
            {"name": "total", "params": [{"name": "since", "type": "timestamptz", "has_default": true}],
             "returns": {"kind": "scalar", "type": "double precision"}, "volatility": "stable"},
            {"name": "lookup", "params": [{"name": "key", "type": "varchar", "has_default": false}],
             "returns": {"kind": "scalar", "type": "numeric"}, "volatility": "immutable"}
        ]),
        "/v1/orgs/acme/functions?offset=4" => json!([]),
        _ => return None,
    };
    Some(reply)
}

fn server() -> Schema {
    Schema {
        seen: RefCell::default(),
    }
}

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stair-gen-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn cli(args: &[&str], dir: &Path, http: &Schema) -> (i32, String, String) {
    let args: Vec<String> = ["stair", "gen"]
        .iter()
        .chain(args)
        .map(|s| (*s).to_owned())
        .collect();
    let env = |key: &str| match key {
        "STAIR_URL" => Some("http://host:8080/".to_owned()),
        "STAIR_TOKEN" => Some("tok".to_owned()),
        "STAIR_ORG" => Some("acme".to_owned()),
        _ => None,
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&args, &env, dir, &mut out, &mut err, http, &NoConsole);
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

/// The file names and texts directly in `dir`, sorted by name.
fn files_in(dir: &Path) -> Vec<(String, String)> {
    let mut files: Vec<(String, String)> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, fs::read_to_string(&path).unwrap())
        })
        .collect();
    files.sort();
    files
}

fn expected(lang: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/gen")
        .join(lang)
}

fn renders_the_committed_files(lang: &str) {
    let dir = dir(lang);
    let http = server();
    let (code, _, err) = cli(&["types", "--lang", lang, "--out", "types"], &dir, &http);
    assert_eq!(code, 0, "{err}");

    let written = files_in(&dir.join("types"));
    assert_eq!(written, files_in(&expected(lang)));
    for (name, text) in &written {
        assert!(!text.contains(&REVISION.to_string()), "{name}");
    }
    let sent: Vec<String> = http
        .seen
        .borrow()
        .iter()
        .map(|request| {
            assert_eq!(request.method, Method::GET);
            request.url.to_string()
        })
        .collect();
    assert_eq!(sent.len(), 3 + 7 + 3, "{sent:?}");
    assert!(sent.iter().all(|url| !url.contains("limit")), "{sent:?}");
    assert!(sent.iter().all(|url| !url.contains("whoami")), "{sent:?}");

    let (code, out, err) = cli(
        &["types", "--lang", lang, "--out", "types", "--check"],
        &dir,
        &server(),
    );
    assert_eq!((code, out.as_str(), err.as_str()), (0, "", ""));
}

#[test]
fn gen_ts_renders_the_committed_files() {
    renders_the_committed_files("ts");
}

#[test]
fn gen_py_renders_the_committed_files() {
    renders_the_committed_files("py");
}

#[test]
fn gen_check_names_stale_and_drifted_files_only_and_write_clears_them() {
    let dir = dir("check");
    let out = dir.join("types");
    let check = ["types", "--lang", "ts", "--out", "types", "--check"];
    let write = ["types", "--lang", "ts", "--out", "types"];
    assert_eq!(cli(&write, &dir, &server()).0, 0);
    let header = "// Generated by stair gen types. Do not edit.\n";
    fs::write(
        out.join("t_gone.ts"),
        format!("{header}export type GoneRow = {{}};\n"),
    )
    .unwrap();
    fs::write(out.join("mine.ts"), "export const mine = 1;\n").unwrap();
    fs::write(out.join("notes.md"), header).unwrap();

    let (code, _, err) = cli(&check, &dir, &server());
    assert_eq!(code, 1);
    let named: Vec<&str> = err.lines().skip(1).collect();
    assert_eq!(named, [out.join("t_gone.ts").display().to_string()]);

    let (code, stdout, _) = cli(&write, &dir, &server());
    assert_eq!(code, 0);
    assert!(stdout.contains("deleted"), "{stdout}");
    assert!(!out.join("t_gone.ts").exists());
    assert!(out.join("mine.ts").exists());
    assert!(out.join("notes.md").exists());
    assert_eq!(cli(&check, &dir, &server()).0, 0);

    fs::write(out.join("functions.ts"), header).unwrap();
    fs::remove_file(out.join("index.ts")).unwrap();
    let (code, _, err) = cli(&check, &dir, &server());
    assert_eq!(code, 1);
    let named: Vec<&str> = err.lines().skip(1).collect();
    assert_eq!(
        named,
        [
            out.join("functions.ts").display().to_string(),
            out.join("index.ts").display().to_string()
        ]
    );
}

#[test]
fn gen_usage_errors_exit_2_and_send_nothing() {
    let dir = dir("usage");
    for args in [
        &[][..],
        &["stuff"],
        &["types"],
        &["types", "--lang", "rb", "--out", "x"],
        &["types", "--lang", "ts"],
        &["types", "--out", "x"],
        &["types", "--lang", "py", "--out"],
        &["types", "--lang", "ts", "--out", "x", "--bogus"],
        &["types", "--lang", "ts", "--out", "x", "extra"],
    ] {
        let http = server();
        let (code, _, err) = cli(args, &dir, &http);
        assert_eq!(code, 2, "{args:?}: {err}");
        assert!(err.starts_with("usage: stair gen types"), "{args:?}: {err}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
    }
    assert!(!dir.join("x").exists());
}
