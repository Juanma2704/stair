// SPDX-License-Identifier: Apache-2.0
//! `run` with a fake `Http`, a fake `Console` and a temp dir; the working files and the
//! sidecars are real. Each test names the reply the server gives for each request it sends.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use stair_cli::{Console, Http, HttpReply, HttpRequest, Method, Precondition, run};

/// The server's `sha256:` token over `text`, as the controller computes it.
fn token(text: &str) -> String {
    format!("sha256:{:x}", Sha256::digest(text.as_bytes()))
}

struct Fake {
    replies: RefCell<VecDeque<Result<HttpReply, String>>>,
    seen: RefCell<Vec<HttpRequest>>,
}

impl Http for Fake {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        self.seen.borrow_mut().push(r);
        self.replies
            .borrow_mut()
            .pop_front()
            .unwrap_or_else(|| Ok(reply(200, None, "{}")))
    }
}

fn reply(status: u16, etag: Option<&str>, body: &str) -> HttpReply {
    HttpReply {
        status,
        etag: etag.map(str::to_owned),
        body: body.to_owned(),
    }
}

/// A server that answers each request in order.
fn server(replies: Vec<HttpReply>) -> Fake {
    Fake {
        replies: RefCell::new(replies.into_iter().map(Ok).collect()),
        seen: RefCell::default(),
    }
}

impl Fake {
    fn sent(&self) -> usize {
        self.seen.borrow().len()
    }

    fn method_at(&self, index: usize) -> Method {
        self.seen.borrow()[index].method.clone()
    }
}

/// Answers the question with `answer`, and counts the questions.
struct Ask {
    answer: Option<bool>,
    asked: Cell<u32>,
}

impl Console for Ask {
    fn confirm(&self, _question: &str) -> Option<bool> {
        self.asked.set(self.asked.get() + 1);
        self.answer
    }
}

fn no_terminal() -> Ask {
    Ask {
        answer: None,
        asked: Cell::new(0),
    }
}

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stair-cli-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn cli_with(
    args: &[&str],
    dir: &Path,
    http: &Fake,
    ask: &Ask,
    org_env: Option<&str>,
) -> (i32, String, String) {
    let args: Vec<String> = ["stair"]
        .iter()
        .chain(args)
        .map(|s| (*s).to_owned())
        .collect();
    let env = move |key: &str| match key {
        "STAIR_URL" => Some("http://host:8080/".to_owned()),
        "STAIR_TOKEN" => Some("tok".to_owned()),
        "STAIR_ORG" => org_env.map(str::to_owned),
        _ => None,
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(&args, &env, dir, &mut out, &mut err, http, ask);
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn cli(args: &[&str], dir: &Path, http: &Fake) -> (i32, String, String) {
    cli_with(args, dir, http, &no_terminal(), None)
}

fn file_of(dir: &Path, name: &str) -> PathBuf {
    dir.join(".stair").join(name)
}

fn read(path: PathBuf) -> String {
    fs::read_to_string(path).unwrap()
}

fn json_of(path: PathBuf) -> serde_json::Value {
    serde_json::from_str(&read(path)).unwrap()
}

const PLAN: &str = r#"{"revision":"sha256:now","changes":[
  {"kind":"table","name":"items","action":"create","detail":""},
  {"kind":"source","name":"cnc","action":"change","detail":"streams"},
  {"kind":"table","name":"old","action":"retire","detail":""},
  {"kind":"sink","name":"main","action":"unchanged","detail":""}]}"#;

#[test]
fn pull_writes_the_file_then_the_sidecar() {
    let dir = dir("pull");
    let body = "{\"a\":1}";
    let http = server(vec![reply(
        200,
        Some(&format!("\"{}\"", token(body))),
        body,
    )]);

    let (code, out, _) = cli(&["config", "pull", "acme"], &dir, &http);

    assert_eq!(code, 0);
    assert_eq!(out, format!("pulled acme at {}\n", token(body)));
    assert_eq!(read(file_of(&dir, "acme.json")), body);
    assert_eq!(
        read(file_of(&dir, "acme.json.revision")),
        format!("{}\n", token(body))
    );
    assert_eq!(http.sent(), 1);
    assert_eq!(
        http.seen.borrow()[0].url.as_str(),
        "http://host:8080/v1/orgs/acme/config"
    );
}

#[test]
fn a_refused_pull_writes_nothing() {
    let dir = dir("pull-refused");
    let http = server(vec![reply(404, None, "{\"code\":\"not_found\"}")]);

    let (code, out, err) = cli(&["config", "pull", "acme"], &dir, &http);

    assert_eq!((code, out.as_str()), (1, ""));
    assert!(err.contains("not_found"));
    assert!(!file_of(&dir, "acme.json").exists());
}

#[test]
fn the_org_segment_is_the_plain_name_in_the_path() {
    let dir = dir("path");
    let http = server(vec![reply(200, Some("\"sha256:r\""), "{}")]);

    cli(&["config", "pull", "a_b-c"], &dir, &http);

    assert_eq!(http.seen.borrow()[0].url.path(), "/v1/orgs/a_b-c/config");
}

#[test]
fn an_org_name_that_is_not_a_plain_name_is_refused_before_any_file_or_request() {
    let dir = dir("bad-name");
    let http = server(vec![]);

    let (code, _, err) = cli(&["config", "pull", "../escape"], &dir, &http);

    assert_eq!(code, 2);
    assert!(err.contains("not a plain name"));
    assert_eq!(http.sent(), 0);
    assert!(!dir.join("escape.json").exists());
}

#[test]
fn switch_pulls_a_new_org_and_selects_it() {
    let dir = dir("switch");
    let body = "{\"sources\":{}}";
    let http = server(vec![
        reply(200, None, r#"{"orgs":[{"org_id":"acme"}]}"#),
        reply(200, Some(&format!("\"{}\"", token(body))), body),
    ]);

    let (code, out, _) = cli(&["link", "acme"], &dir, &http);

    assert_eq!(code, 0);
    assert!(out.starts_with("linked acme; the project exists: pulled its stored config at"));
    assert!(out.contains("`stair config apply`, not --new"));
    assert_eq!(read(file_of(&dir, "org")), "acme\n");
    assert_eq!(read(file_of(&dir, "acme.json")), body);
}

#[test]
fn switch_to_an_org_with_no_config_selects_it_and_says_how_to_start() {
    let dir = dir("switch-404");
    let http = server(vec![
        reply(200, None, r#"{"orgs":[{"org_id":"acme"}]}"#),
        reply(404, None, "{\"code\":\"not_found\"}"),
    ]);

    let (code, out, _) = cli(&["link", "acme"], &dir, &http);

    assert_eq!(code, 0);
    assert_eq!(
        out,
        "linked acme; no stored config: add entries, then config diff --new and config apply --new\n"
    );
    assert_eq!(read(file_of(&dir, "org")), "acme\n");
    assert!(!file_of(&dir, "acme.json").exists());
}

#[test]
fn switch_keeps_an_existing_working_file_and_sends_nothing() {
    let dir = dir("switch-keep");
    let http = server(vec![reply(200, None, r#"{"orgs":[{"org_id":"acme"}]}"#)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "acme.json"), "{\"local\":true}").unwrap();

    let (code, out, _) = cli(&["link", "acme"], &dir, &http);

    assert_eq!(code, 0);
    assert_eq!(out, "linked acme; kept the working file\n");
    assert_eq!(read(file_of(&dir, "acme.json")), "{\"local\":true}");
    assert_eq!(http.sent(), 1, "only the project list");
}

#[test]
fn pull_refuses_an_edited_file_and_force_overwrites_it() {
    let dir = dir("pull-edited");
    let http = server(vec![reply(
        200,
        Some(&format!("\"{}\"", token("{\"x\":1}"))),
        "{\"x\":1}",
    )]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    // An entry added locally has no sidecar, so it counts as edited.
    cli(
        &["config", "add", "sink", "main", "--spec", "{}"],
        &dir,
        &http,
    );

    let (code, _, err) = cli(&["config", "pull", "acme"], &dir, &http);

    assert_eq!(code, 1);
    assert!(err.contains("stair config apply acme"));
    assert!(err.contains("--force"));
    assert_eq!(http.sent(), 0, "the refusal sends no request");

    let (code, _, _) = cli(&["config", "pull", "acme", "--force"], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(read(file_of(&dir, "acme.json")), "{\"x\":1}");
}

#[test]
fn add_and_remove_change_the_working_file_and_send_nothing() {
    let dir = dir("add-remove");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();

    let (code, _, _) = cli(
        &[
            "config",
            "add",
            "source",
            "cnc",
            "--spec",
            "{\"type\":\"kafka\",\"streams\":[]}",
        ],
        &dir,
        &http,
    );
    assert_eq!(code, 0);
    cli(
        &[
            "config",
            "add",
            "stream-workflow",
            "wf",
            "--spec",
            "{\"tables\":[]}",
        ],
        &dir,
        &http,
    );
    let doc = json_of(file_of(&dir, "acme.json"));
    assert_eq!(doc["sources"]["cnc"]["type"], "kafka");
    assert_eq!(doc["stream"]["workflows"][0]["name"], "wf");

    let (code, _, _) = cli(&["config", "remove", "source", "cnc"], &dir, &http);
    assert_eq!(code, 0);
    assert!(
        json_of(file_of(&dir, "acme.json"))["sources"]
            .get("cnc")
            .is_none()
    );
    assert_eq!(http.sent(), 0, "add and remove open no connection");
}

#[test]
fn add_function_places_sql_and_typed_flags_as_given() {
    let dir = dir("add-function");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();

    let (code, _, err) = cli(
        &[
            "config",
            "add",
            "function",
            "total",
            "SELECT 1",
            "--returns",
            "{\"kind\":\"scalar\",\"type\":\"integer\"}",
            "--params",
            "[]",
            "--volatility",
            "stable",
        ],
        &dir,
        &http,
    );

    assert_eq!(code, 0, "{err}");
    let doc = json_of(file_of(&dir, "acme.json"));
    assert_eq!(
        doc["functions"][0],
        serde_json::json!({
            "name": "total",
            "sql": "SELECT 1",
            "returns": {"kind": "scalar", "type": "integer"},
            "params": [],
            "volatility": "stable"
        })
    );
    let (code, _, err) = cli(
        &["config", "add", "function", "total", "SELECT 2"],
        &dir,
        &http,
    );
    assert_eq!(
        code, 1,
        "a second function of the same name is refused: {err}"
    );
    let (code, _, err) = cli(
        &[
            "config",
            "add",
            "function",
            "f",
            "SELECT 1",
            "--returns",
            "nope",
        ],
        &dir,
        &http,
    );
    assert_eq!((code, err.contains("--returns is not JSON")), (2, true));
    let (code, _, err) = cli(
        &["config", "add", "source", "s", "--returns", "[]"],
        &dir,
        &http,
    );
    assert_eq!((code, err.contains("function only")), (2, true));
}

#[test]
fn add_set_places_nested_values_and_json_merges_top_level_keys() {
    let dir = dir("add-set");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();

    let (code, _, _) = cli(
        &[
            "config",
            "add",
            "source",
            "cnc",
            "--set",
            "streams[0].name=state",
            "--set",
            "streams[0].label=\"cnc_state\"",
            "--spec",
            "{\"type\":\"kafka\"}",
        ],
        &dir,
        &http,
    );

    assert_eq!(code, 0);
    assert_eq!(
        json_of(file_of(&dir, "acme.json"))["sources"]["cnc"],
        serde_json::json!({
            "streams": [{"name": "state", "label": "cnc_state"}],
            "type": "kafka"
        })
    );
}

#[test]
fn add_refuses_a_name_that_exists_and_a_remove_of_a_missing_name() {
    let dir = dir("add-refuse");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    cli(
        &["config", "add", "sink", "main", "--spec", "{}"],
        &dir,
        &http,
    );

    let (code, _, err) = cli(
        &["config", "add", "sink", "main", "--spec", "{}"],
        &dir,
        &http,
    );
    assert_eq!(code, 1);
    assert!(err.contains("already exists"));

    let (code, _, err) = cli(&["config", "remove", "sink", "absent"], &dir, &http);
    assert_eq!(code, 1);
    assert!(err.contains("no entry"));

    let (code, _, _) = cli(&["config", "add", "widget", "x"], &dir, &http);
    assert_eq!(code, 2);
    assert_eq!(http.sent(), 0);
}

#[test]
fn remove_of_a_table_points_at_retire_and_purge() {
    let dir = dir("remove-table");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    cli(
        &["config", "add", "table", "orders", "--spec", "{}"],
        &dir,
        &http,
    );

    let (code, _, err) = cli(&["config", "remove", "table", "orders"], &dir, &http);

    assert_eq!(code, 1);
    assert!(err.contains("retire") && err.contains("purge"));
    assert!(
        json_of(file_of(&dir, "acme.json"))["tables"]
            .get("orders")
            .is_some()
    );
}

#[test]
fn plan_prints_each_change_and_the_count_and_sends_no_stair_by() {
    let dir = dir("plan");
    let http = server(vec![reply(200, None, PLAN)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();

    let (code, out, _) = cli(&["config", "diff"], &dir, &http);

    assert_eq!(code, 0);
    assert_eq!(
        out,
        "+ table items\n~ source cnc: streams\n- table old\n= sink main\nPlan: 1 to create, 1 to change, 1 to retire.\n"
    );
    let seen = http.seen.borrow();
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/plan");
    assert!(seen[0].by.is_empty(), "plan sends no Stair-By");
    assert!(matches!(&seen[0].precondition, Some(Precondition::IfMatch(r)) if r == "sha256:old"));
}

#[test]
fn plan_with_a_refused_row_exits_1() {
    let dir = dir("plan-refused");
    let refused = r#"{"revision":"","changes":[{"kind":"document","name":"acme","action":"refused","detail":"table `orders` is under both `tables` and `retire`"}]}"#;
    let http = server(vec![reply(200, None, refused)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();

    let (code, out, err) = cli(&["config", "diff", "--new"], &dir, &http);

    assert_eq!(code, 1);
    assert!(out.contains("! document acme: table `orders` is under both"));
    assert!(err.contains("1 row(s) refused"));
    assert!(matches!(
        http.seen.borrow()[0].precondition,
        Some(Precondition::IfNoneMatch)
    ));
}

#[test]
fn plan_json_prints_the_server_body_and_a_first_plan_needs_new() {
    let dir = dir("plan-json");
    let http = server(vec![reply(200, None, PLAN)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();

    let (code, out, err) = cli(&["config", "diff", "--json"], &dir, &http);

    assert_eq!(code, 1, "no revision and no --new: {err}");
    assert_eq!(http.sent(), 0);
    let (code, out2, _) = cli(&["config", "diff", "--new", "--json"], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(out2.trim_end(), PLAN);
    assert!(out.is_empty());
}

#[test]
fn apply_sends_the_put_after_the_plan_and_rewrites_the_sidecar() {
    let dir = dir("apply");
    let http = server(vec![
        reply(
            200,
            None,
            "{\"revision\":\"sha256:now\",\"changes\":[{\"kind\":\"table\",\"name\":\"items\",\"action\":\"create\",\"detail\":\"\"}]}",
        ),
        reply(200, Some("\"sha256:new\""), "{\"revision\":\"sha256:new\"}"),
    ]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{\"doc\":true}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();
    let ask = Ask {
        answer: Some(true),
        asked: Cell::new(0),
    };

    let (code, out, _) = cli_with(&["config", "apply"], &dir, &http, &ask, None);

    assert_eq!(code, 0);
    assert!(out.starts_with("+ table items\n"));
    assert!(out.contains("sha256:new"));
    assert_eq!(ask.asked.get(), 1);
    assert_eq!(http.method_at(0), Method::POST);
    assert_eq!(http.method_at(1), Method::PUT);
    let seen = http.seen.borrow();
    assert_eq!(seen[1].body.as_deref(), Some("{\"doc\":true}"));
    assert!(matches!(&seen[1].precondition, Some(Precondition::IfMatch(r)) if r == "sha256:old"));
    assert_eq!(read(file_of(&dir, "acme.json.revision")), "sha256:new\n");
}

#[test]
fn apply_with_a_refused_row_sends_no_put() {
    let dir = dir("apply-refused");
    let refused = r#"{"revision":"","changes":[{"kind":"document","name":"acme","action":"refused","detail":"bad"}]}"#;
    let http = server(vec![reply(200, None, refused)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();

    let (code, out, err) = cli_with(
        &["config", "apply", "--yes"],
        &dir,
        &http,
        &no_terminal(),
        None,
    );

    assert_eq!(code, 1);
    assert!(out.contains("! document acme: bad"));
    assert!(err.contains("nothing was sent"));
    assert_eq!(http.sent(), 1, "the plan only");
    assert_eq!(read(file_of(&dir, "acme.json.revision")), "sha256:old\n");
}

#[test]
fn a_declined_apply_sends_no_put() {
    let dir = dir("apply-declined");
    let http = server(vec![reply(200, None, PLAN)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();
    let ask = Ask {
        answer: Some(false),
        asked: Cell::new(0),
    };

    let (code, _, err) = cli_with(&["config", "apply"], &dir, &http, &ask, None);

    assert_eq!(code, 1);
    assert!(err.contains("apply declined"));
    assert_eq!(ask.asked.get(), 1);
    assert_eq!(http.sent(), 1);
}

#[test]
fn apply_yes_skips_the_question_and_no_terminal_needs_it() {
    let dir = dir("apply-yes");
    let http = server(vec![
        reply(200, None, "{\"revision\":\"\",\"changes\":[]}"),
        reply(200, Some("\"sha256:a\""), "{}"),
        reply(200, None, PLAN),
    ]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();
    let asked = Ask {
        answer: Some(false),
        asked: Cell::new(0),
    };

    let (code, _, _) = cli_with(&["config", "apply", "--yes"], &dir, &http, &asked, None);
    assert_eq!(code, 0);
    assert_eq!(asked.asked.get(), 0, "--yes never asks");

    let (code, out, err) = cli_with(&["config", "apply"], &dir, &http, &no_terminal(), None);
    assert_eq!(code, 2, "no terminal: nobody to ask, so nothing is sent");
    assert!(!out.is_empty(), "the plan is still printed");
    assert!(err.contains("--yes"), "{err}");
    assert_eq!(http.sent(), 3, "plan and PUT, then the plan only");
    assert_eq!(read(file_of(&dir, "acme.json.revision")), "sha256:a\n");
}

#[test]
fn ls_prints_the_live_state_as_a_table_and_the_orgs() {
    let dir = dir("ls");
    let state = r#"{"rows":[
      {"kind":"table","name":"orders","state":"live","detail":"t1 schema 1"},
      {"kind":"source","name":"cnc","state":"pending","detail":""}]}"#;
    let http = server(vec![
        reply(200, None, state),
        reply(200, None, state),
        reply(
            200,
            None,
            "{\"orgs\":[{\"org_id\":\"acme\",\"revision\":\"sha256:r\"}]}",
        ),
    ]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();

    let (code, out, _) = cli(&["config", "list"], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "KIND    NAME    STATE    DETAIL\ntable   orders  live     t1 schema 1\nsource  cnc     pending\n"
    );

    let (code, out, _) = cli(&["config", "list", "table"], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(
        out,
        "KIND   NAME    STATE  DETAIL\ntable  orders  live   t1 schema 1\n"
    );

    let (code, _, err) = cli(&["ls", "orgs"], &dir, &http);
    assert_eq!(code, 2);
    assert!(
        err.contains("`stair ls orgs` is now `stair project list`"),
        "{err}"
    );
    assert_eq!(http.sent(), 2);
}

#[test]
fn an_org_comes_from_the_environment_before_the_working_dir() {
    let dir = dir("org-order");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "fromfile\n").unwrap();

    let (_, _, err) = cli_with(
        &["config", "diff"],
        &dir,
        &http,
        &no_terminal(),
        Some("fromenv"),
    );
    assert!(err.contains("no working file for fromenv"), "{err}");
    let (_, _, err) = cli_with(&["config", "diff"], &dir, &http, &no_terminal(), None);
    assert!(err.contains("no working file for fromfile"), "{err}");
    assert_eq!(http.sent(), 0);
}

#[test]
fn retire_posts_the_table_and_purge_needs_yes() {
    let dir = dir("retire");
    let id = "01234567-89ab-cdef-0123-456789abcdef";
    let http = server(vec![]);

    let (code, _, err) = cli(&["tables", "retire", "acme", "orders", "nope"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("table_id is not a UUID"));
    assert!(http.seen.borrow().is_empty());

    let (code, out, _) = cli(&["tables", "retire", "acme", "orders", id], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(out.trim(), "{}");
    let (code, _, err) = cli(&["tables", "purge", "acme", "orders", id], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("needs --yes"), "{err}");
    let (code, _, _) = cli(
        &["tables", "purge", "acme", "orders", id, "--yes"],
        &dir,
        &http,
    );
    assert_eq!(code, 0);
    let seen = http.seen.borrow();
    assert_eq!(seen.len(), 2);
    assert_eq!(
        (&seen[0].method, seen[0].url.path()),
        (&Method::POST, "/v1/orgs/acme/tables/orders/retire")
    );
    assert_eq!(
        seen[0].body.as_deref(),
        Some(format!("{{\"table_id\":\"{id}\"}}").as_str())
    );
    assert_eq!(seen[1].url.path(), "/v1/orgs/acme/tables/orders/purge");
    assert_eq!(seen[0].by, "stair-cli");
    assert!(seen[0].precondition.is_none());
}

#[test]
fn destroy_needs_yes_then_posts_the_org_and_drop_is_retired() {
    let dir = dir("destroy");
    let http = server(vec![]);
    let (code, _, err) = cli(&["project", "delete", "acme"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("needs --yes"), "{err}");
    let (code, _, err) = cli(&["drop", "acme", "--yes"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("`stair drop` is now"), "{err}");
    assert!(http.seen.borrow().is_empty());

    let (code, out, _) = cli(&["project", "delete", "acme", "--yes"], &dir, &http);
    assert_eq!(code, 0);
    assert_eq!(out.trim(), "{}");
    let seen = http.seen.borrow();
    assert_eq!(
        (&seen[0].method, seen[0].url.path()),
        (&Method::POST, "/v1/orgs/acme/destroy")
    );
}

#[test]
fn help_flags_print_the_verbs_and_send_nothing() {
    let dir = dir("help");
    for flag in ["-h", "--help", "-help"] {
        let http = server(vec![]);
        let (code, out, err) = cli(&[flag], &dir, &http);
        assert_eq!(code, 0, "{flag}: {err}");
        assert!(out.contains("stair link <project>"), "{flag}");
        assert!(out.contains("STAIR_URL"), "{flag}");
        assert!(out.contains("Kinds for `config add`: "), "{flag}");
        assert!(err.is_empty(), "{flag}");
        assert_eq!(http.sent(), 0, "{flag}");
    }
}

#[test]
fn usage_and_env_errors_exit_2_and_transport_failure_exits_1() {
    let dir = dir("usage");
    let http = server(vec![]);
    assert_eq!(cli(&[], &dir, &http).0, 2);
    assert_eq!(
        cli(&["config", "pull"], &dir, &http).0,
        2,
        "no org, no working dir"
    );
    assert_eq!(cli(&["config", "pull", "a", "--bogus"], &dir, &http).0, 2);
    assert_eq!(
        cli(
            &["config", "apply", "a", "--new", "--yes", "extra", "more"],
            &dir,
            &http
        )
        .0,
        2
    );
    assert_eq!(cli(&["config", "list", "widget"], &dir, &http).0, 2);
    assert_eq!(cli(&["link", "a", "b"], &dir, &http).0, 2);
    let args = ["stair", "config", "pull", "a"].map(str::to_owned);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    assert_eq!(
        run(
            &args,
            &|_| None,
            &dir,
            &mut out,
            &mut err,
            &http,
            &no_terminal()
        ),
        2
    );
    let down = Fake {
        replies: RefCell::new(VecDeque::from([Err("connection refused".to_owned())])),
        seen: RefCell::default(),
    };
    assert_eq!(cli(&["config", "pull", "a"], &dir, &down).0, 1);
}

#[test]
fn keyless_tables_show_the_badge_and_hint_and_apply_prints_the_warning() {
    let dir = dir("keyless");
    let state = r#"{"rows":[
      {"kind":"table","name":"logs","state":"live","detail":"t1"},
      {"kind":"table","name":"orders","state":"live","detail":"t2"}]}"#;
    let listed = r#"[
      {"name":"logs","kind":"operational","schema_revision":1,"warnings":[
        {"code":"no_key","message":"no key: lake copy is insert-only","hint":"declare a key to mirror updates and deletes"}]},
      {"name":"orders","kind":"operational","schema_revision":1,"warnings":[]}]"#;
    let http = server(vec![reply(200, None, state), reply(200, None, listed)]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();

    let (code, out, _) = cli(&["tables"], &dir, &http);

    assert_eq!(code, 0);
    assert_eq!(
        out,
        "KIND   NAME    STATE  DETAIL\n\
         table  logs    live   t1 [no key: lake copy is insert-only]\n  \
         hint: declare a key to mirror updates and deletes\n\
         table  orders  live   t2\n"
    );
}

#[test]
fn apply_new_on_a_pulled_org_fails_before_any_request_and_names_apply() {
    let dir = dir("apply-new-existing");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    fs::write(file_of(&dir, "acme.json"), "{}").unwrap();
    fs::write(file_of(&dir, "acme.json.revision"), "sha256:old\n").unwrap();

    let (code, _, err) = cli(&["config", "apply", "--new", "--yes"], &dir, &http);

    assert_eq!(code, 1);
    assert!(err.contains("already has a stored config"), "{err}");
    assert!(err.contains("stair config apply acme"), "{err}");
    assert_eq!(http.sent(), 0);
}

#[test]
fn add_replace_overwrites_an_entry_and_a_rerun_is_the_same() {
    let dir = dir("add-replace");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    cli(
        &["config", "add", "sink", "main", "--spec", "{\"a\":1}"],
        &dir,
        &http,
    );

    for _ in 0..2 {
        let (code, _, _) = cli(
            &[
                "config",
                "add",
                "sink",
                "main",
                "--spec",
                "{\"b\":2}",
                "--replace",
            ],
            &dir,
            &http,
        );
        assert_eq!(code, 0);
        assert_eq!(
            json_of(file_of(&dir, "acme.json"))["sinks"]["main"],
            serde_json::json!({"b": 2})
        );
    }
    assert_eq!(http.sent(), 0);
}

#[test]
fn an_internal_error_points_at_the_controller_log_and_the_org() {
    let dir = dir("internal");
    let http = server(vec![reply(
        500,
        None,
        "{\"code\":\"internal\",\"message\":\"Internal error.\",\"hint\":\"Retrying will not help.\"}",
    )]);

    let (code, _, err) = cli(&["config", "pull", "alpha"], &dir, &http);

    assert_eq!(code, 1);
    assert!(err.contains("internal: Internal error."), "{err}");
    assert!(err.contains("controller log"), "{err}");
    assert!(err.contains("(org: alpha)"), "{err}");
}

#[test]
fn pipeline_add_and_remove_take_the_new_kinds_and_send_nothing() {
    let dir = dir("pipeline-kinds");
    let http = server(vec![]);
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "acme\n").unwrap();
    let entries = [
        (
            "schedule",
            "nightly",
            "schedules",
            r#"{"every":"24h","call":{"function":"close_day"}}"#,
        ),
        (
            "materialized-view",
            "daily",
            "materialized_views",
            r#"{"columns":[],"query":"select 1"}"#,
        ),
        (
            "pipeline",
            "stats",
            "pipelines",
            r#"{"views":["daily"],"refresh":{"every":"24h"}}"#,
        ),
    ];

    for (kind, name, key, entry) in entries {
        let (code, _, err) = cli(&["config", "add", kind, name, "--spec", entry], &dir, &http);
        assert_eq!(code, 0, "{kind}: {err}");
        assert_eq!(json_of(file_of(&dir, "acme.json"))[key][0]["name"], name);

        let (code, _, err) = cli(&["config", "remove", kind, name], &dir, &http);
        assert_eq!(code, 0, "{kind}: {err}");
        assert_eq!(
            json_of(file_of(&dir, "acme.json"))[key],
            serde_json::json!([])
        );
    }

    let (code, _, err) = cli(&["config", "add", "batch-workflow", "wf"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("unknown kind"), "{err}");
    assert_eq!(http.sent(), 0);
}

#[test]
fn pipeline_run_verbs_send_the_run_routes() {
    let dir = dir("pipeline-runs");
    let id = "0b1f6c1e-0000-4000-8000-000000000001";
    let http = server(vec![
        reply(200, None, "[]"),
        reply(200, None, "[{\"id\":\"r\"}]"),
        reply(200, None, "{}"),
        reply(204, None, ""),
    ]);
    let org = Some("acme");
    let run = |args: &[&str]| cli_with(args, &dir, &http, &no_terminal(), org);

    assert_eq!(run(&["schedules"]).0, 0);
    let (code, out, _) = run(&[
        "runs", "list", "--status", "failed", "--view", "a&b", "--limit", "5",
    ]);
    assert_eq!((code, out.as_str()), (0, "[{\"id\":\"r\"}]\n"));
    assert_eq!(run(&["runs", "get", id]).0, 0);
    let (code, out, err) = run(&["runs", "cancel", id]);
    assert_eq!((code, out.as_str()), (0, "ok\n"), "{err}");

    let urls: Vec<String> = http
        .seen
        .borrow()
        .iter()
        .map(|r| r.url.as_str().to_owned())
        .collect();
    assert_eq!(
        urls,
        [
            "http://host:8080/v1/orgs/acme/schedules".to_owned(),
            "http://host:8080/v1/orgs/acme/runs?status=failed&view=a%26b&limit=5".to_owned(),
            format!("http://host:8080/v1/orgs/acme/runs/{id}"),
            format!("http://host:8080/v1/orgs/acme/runs/{id}/cancel"),
        ]
    );
    assert_eq!(http.method_at(0), Method::GET);
    assert_eq!(http.method_at(3), Method::POST);
}

/// P12.48 ST7: a line for each synced table under the view that fills it, and none under a view
/// that fills none.
#[test]
fn pipeline_run_detail_shows_the_syncs_under_their_view() {
    let dir = dir("pipeline-run-detail");
    let body = r#"{"id":"0b1f","kind":"pipeline","name":"scores","status":"failed","cause":"schedule","caused_by":"scores","asked_by":null,"attempts":1,"due_at":"2026-12-26T10:00:00Z","next_attempt_at":"2026-12-26T10:00:00Z","started_at":"2026-12-26T10:00:01Z","finished_at":null,"error":null,"views":[{"view":"plain_view","status":"success","tries":1,"rows":1,"error":null},{"view":"score_view","status":"success","tries":1,"rows":48210,"error":null,"syncs":[{"table":"customer_score","status":"failed","tries":3,"rows":null,"error":{"code":"sync_lock_busy","detail":null}},{"table":"top\u001b[2J","status":"success","tries":2,"rows":1200345,"error":null}]}]}"#;
    let function = r#"{"id":"0b20","kind":"function","name":"sweep","status":"failed","cause":"admin","caused_by":null,"asked_by":"user:ana","attempts":2,"due_at":"2026-12-26T10:00:00Z","error":{"code":"database","detail":"boom"},"args":{"days":7}}"#;
    let http = server(vec![
        reply(200, None, body),
        reply(200, None, body),
        reply(200, None, function),
    ]);
    let org = Some("acme");
    let run = |args: &[&str]| cli_with(args, &dir, &http, &no_terminal(), org);

    let (code, out, err) = run(&["runs", "get", "0b1f"]);
    assert_eq!(code, 0, "{err}");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines[0], "pipeline scores: failed");
    assert!(lines.contains(&"cause       schedule scores"), "{out}");
    let refreshes = &lines[lines.len() - 4..];
    assert_eq!(refreshes[0], "plain_view           success  1 try    1 row");
    assert_eq!(
        refreshes[1],
        "score_view           success  1 try    48,210 rows"
    );
    assert_eq!(
        refreshes[2],
        "  -> customer_score  failed   3 tries  sync_lock_busy"
    );
    assert!(refreshes[3].ends_with("success  2 tries  1,200,345 rows"));
    assert!(!out.contains('\u{1b}'), "{out}");

    let (code, out, _) = run(&["runs", "get", "0b1f", "--output", "json"]);
    assert_eq!((code, out), (0, format!("{body}\n")));

    let (_, out, _) = run(&["runs", "get", "0b20"]);
    assert!(out.contains("error       database boom\n"), "{out}");
    assert!(out.ends_with("args        {\"days\":7}\n"), "{out}");
}

#[test]
fn pipeline_run_verbs_refuse_bad_words_before_any_request_and_report_a_refusal() {
    let dir = dir("pipeline-runs-refused");
    let http = server(vec![reply(409, None, "{\"code\":\"conflict\"}")]);
    let org = Some("acme");
    let run = |args: &[&str]| cli_with(args, &dir, &http, &no_terminal(), org);

    for args in [
        &["runs"][..],
        &["runs", "get", ".."],
        &["runs", "get"],
        &["runs", "get", "0b1f", "--output", "xml"],
        &["runs", "cancel", "a/b"],
        &["runs", "list", "--status"],
        &["runs", "list", "--colour", "red"],
        &["schedules", "nightly"],
    ] {
        assert_eq!(run(args).0, 2, "{args:?}");
    }
    assert_eq!(http.sent(), 0);

    let (code, out, err) = run(&["runs", "cancel", "0b1f"]);
    assert_eq!((code, out.as_str()), (1, ""));
    assert!(err.contains("conflict"), "{err}");
}

const STRING: &str = "postgresql://app:secret@db.test:5432/p?sslmode=verify-full";

fn login_of(extra: &str) -> HttpReply {
    reply(
        200,
        None,
        &format!(r#"{{"state":"ready","url":"{STRING}"{extra}}}"#),
    )
}

#[test]
fn p1313_db_prints_the_string_alone_and_the_rest_on_stderr() {
    let dir = dir("db");
    let http = server(vec![login_of(
        r#","lake":"no_extension","waiting_rows":3,"refused_rows":1"#,
    )]);

    let (code, out, err) = cli(&["db", "--org", "acme"], &dir, &http);

    assert_eq!(code, 0, "{err}");
    assert_eq!(out, format!("{STRING}\n"));
    for said in [
        "sslrootcert",
        "Supabase's own root certificate",
        "Lake tables are missing: the project's database has no postgres_fdw",
        "wait to reach their table: 3.",
        "not in their table: 1.",
        "row rules",
        "not counted",
        "names of tables and columns",
    ] {
        assert!(err.contains(said), "{said}: {err}");
    }
    assert!(!err.contains("secret"), "{err}");
    assert_eq!(http.sent(), 1);
    assert_eq!(http.method_at(0), Method::GET);
    assert_eq!(
        http.seen.borrow()[0].url.path(),
        "/v1/orgs/acme/database-login"
    );
}

#[test]
fn p1313_db_answers_json_like_every_command() {
    let dir = dir("db-json");
    let http = server(vec![login_of(""), login_of("")]);
    let string = serde_json::json!({ "url": STRING });

    let (code, out, err) = cli(&["db", "--org", "acme", "--json"], &dir, &http);
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&out).unwrap(),
        string
    );

    let change = ["db", "password", "-y", "--org", "acme", "--json"];
    let (code, out, err) = cli(&change, &dir, &http);
    assert_eq!(code, 0, "{err}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&out).unwrap(),
        string
    );
}

#[test]
fn p1313_db_names_no_certificate_beside_a_string_without_tls() {
    let dir = dir("db-local");
    let url = "postgresql://app:secret@localhost:5432/p?sslmode=disable";
    let body = serde_json::json!({"state": "ready", "url": url, "lake": "ready"}).to_string();
    let http = server(vec![reply(200, None, &body)]);

    let (code, out, err) = cli(&["db", "--org", "acme"], &dir, &http);

    assert_eq!((code, out), (0, format!("{url}\n")), "{err}");
    for unsaid in ["sslrootcert", "root certificate"] {
        assert!(!err.contains(unsaid), "{err}");
    }
}

#[test]
fn p1313_db_gives_both_ways_out_of_a_vendors_database_and_no_revoke() {
    let dir = dir("db-vendor");
    let body = r#"{"state":"none","reason":"vendor_database:postgres"}"#;
    let http = server(vec![reply(200, None, body)]);

    let (code, out, err) = cli(&["db", "--org", "acme"], &dir, &http);

    assert_eq!((code, out.as_str()), (1, ""));
    for said in [
        "database `postgres`",
        "STAIR_ORG_PG_MAINTENANCE_DB",
        "move the catalog",
    ] {
        assert!(err.contains(said), "{said}: {err}");
    }
    assert!(!err.contains("REVOKE"), "{err}");
}

#[test]
fn p1313_db_without_a_string_says_why_and_exits_1() {
    for (reason, said) in [
        ("no_address", "STAIR_DATABASE_LOGIN_ADDRESS"),
        ("not_enforced", "STAIR_AUTH_MODE=enforce"),
        (
            "open_database:postgres",
            "REVOKE CONNECT ON DATABASE \"postgres\" FROM PUBLIC",
        ),
        ("next_deploy", "stair db password"),
        ("something_new", "something_new"),
    ] {
        let dir = dir("db-none");
        let body = serde_json::json!({"state": "none", "reason": reason}).to_string();
        let http = server(vec![reply(200, None, &body)]);

        let (code, out, err) = cli(&["db", "--org", "acme"], &dir, &http);

        assert_eq!((code, out.as_str()), (1, ""), "{reason}");
        assert!(err.contains(said), "{reason}: {err}");
    }
}

#[test]
fn p1313_db_password_asks_before_it_changes() {
    let dir = dir("db-password");
    let change = ["db", "password", "--org", "acme"];
    for answer in [Some(false), None] {
        let http = server(vec![]);
        let ask = Ask {
            answer,
            asked: Cell::new(0),
        };

        let (code, out, err) = cli_with(&change, &dir, &http, &ask, None);

        assert_eq!((code, out.as_str(), http.sent()), (1, "", 0), "{err}");
        assert!(err.contains("loses its database"), "{err}");
    }

    let http = server(vec![login_of(""), login_of("")]);
    let ask = Ask {
        answer: Some(true),
        asked: Cell::new(0),
    };
    let (code, out, err) = cli_with(&change, &dir, &http, &ask, None);
    assert_eq!((code, ask.asked.get()), (0, 1), "{err}");
    assert_eq!(out, format!("{STRING}\n"));
    assert!(!err.contains("secret"), "{err}");

    let (code, out, _) = cli_with(
        &["db", "password", "--yes"],
        &dir,
        &http,
        &no_terminal(),
        Some("acme"),
    );
    assert_eq!((code, out), (0, format!("{STRING}\n")));
    for at in [0, 1] {
        assert_eq!(http.method_at(at), Method::POST);
        assert_eq!(
            http.seen.borrow()[at].url.path(),
            "/v1/orgs/acme/database-login/password"
        );
    }
}

#[test]
fn p1313_db_password_says_it_changed_when_no_string_can_be_shown() {
    let dir = dir("db-no-ref");
    let http = server(vec![reply(
        200,
        None,
        r#"{"state":"none","reason":"no_project_ref"}"#,
    )]);

    let (code, out, err) = cli_with(
        &["db", "password", "--yes", "--org", "acme"],
        &dir,
        &http,
        &no_terminal(),
        None,
    );

    assert_eq!((code, out.as_str()), (0, ""), "{err}");
    assert!(err.contains("The password is changed"), "{err}");
    assert!(err.contains("db.<ref>.supabase.co"), "{err}");
}

#[test]
fn p1313_db_reports_a_refusal_and_takes_no_other_word() {
    let dir = dir("db-refused");
    let body = r#"{"code":"database_login_unavailable","message":"no string: next_deploy."}"#;
    let http = server(vec![reply(409, None, body)]);

    let (code, out, err) = cli(&["db", "password", "--yes", "--org", "acme"], &dir, &http);

    assert_eq!((code, out.as_str()), (1, ""));
    assert!(err.contains("database_login_unavailable"), "{err}");

    let http = server(vec![]);
    for args in [
        &["db", "drop"][..],
        &["db", "--yes"],
        &["db", "password", "--org"],
    ] {
        let (code, _, err) = cli(args, &dir, &http);
        assert_eq!(code, 2, "{args:?}: {err}");
    }
    assert_eq!(http.sent(), 0);
}

#[test]
fn an_old_name_fails_and_names_the_new_one() {
    let dir = dir("renamed");
    let http = server(vec![]);
    for (old, new) in [
        (&["plan-nothing"][..], "stair help"),
        (&["pull"], "config pull"),
        (&["add"], "config add"),
        (&["remove"], "config remove"),
        (&["ls"], "config list"),
        (&["ls", "projects"], "project list"),
        (&["apply"], "config apply"),
        (&["projects"], "project list"),
        (&["use", "acme"], "project use"),
        (&["org"], "project use"),
        (&["switch", "project", "acme"], "link"),
        (&["switch", "org", "acme"], "link"),
        (&["destroy", "acme"], "project delete"),
        (&["retire", "a", "b", "c"], "tables retire"),
        (&["purge", "a", "b", "c"], "tables purge"),
        (&["view", "orders"], "head"),
        (&["drop", "x"], "tables retire"),
        (&["token", "mint", "x"], "token create"),
        (&["deploy-key", "mint", "x"], "deploy-key create"),
    ] {
        let (code, out, err) = cli(old, &dir, &http);
        assert_eq!((code, out.as_str()), (2, ""), "{old:?}");
        assert!(err.contains(new), "{old:?}: {err}");
    }
    let (code, _, err) = cli(&["--json", "deploy"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("runs in your app's SDK"), "{err}");
    let (code, _, err) = cli(&["config", "add", "sink", "s", "--json", "{}"], &dir, &http);
    assert_eq!(code, 2);
    assert!(err.contains("--spec"), "{err}");
    assert_eq!(http.sent(), 0);
}

#[test]
fn json_puts_one_value_on_stdout_and_a_failure_on_stderr() {
    let dir = dir("json");
    let body = r#"{"code":"forbidden","message":"No."}"#;
    // The second command names no org, so it asks `/v1/instance` first.
    let http = server(vec![
        reply(204, None, ""),
        reply(200, None, MULTI_ORG),
        reply(403, None, body),
    ]);
    let remove = ["group", "rm", "ops", "--org", "acme", "-y", "--json"];

    let (code, out, err) = cli(&remove, &dir, &http);
    assert_eq!((code, out.as_str()), (0, "{\"ok\":true}\n"));
    assert_eq!(err, "project: acme\n");

    let (code, out, err) = cli(&["config", "list", "--json"], &dir, &http);
    assert_eq!((code, out.as_str()), (2, ""));
    let error: serde_json::Value = serde_json::from_str(&err).unwrap();
    assert_eq!(error["error"]["code"], "usage");

    let (code, _, err) = cli_with(
        &["config", "list", "--json"],
        &dir,
        &http,
        &no_terminal(),
        Some("acme"),
    );
    assert_eq!(code, 1);
    let error: serde_json::Value = serde_json::from_str(&err).unwrap();
    assert_eq!(error["error"]["code"], "forbidden");

    let (_, out, _) = cli(&["help", "--json"], &dir, &http);
    let help: serde_json::Value = serde_json::from_str(&out).unwrap();
    let diff = help["commands"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["command"] == "config diff")
        .unwrap();
    assert_eq!(diff["flags"], serde_json::json!(["--new"]));
}

#[test]
fn a_destructive_command_asks_or_needs_yes() {
    let dir = dir("destructive");
    for args in [
        &["token", "revoke", "t1", "--org", "acme"][..],
        &["token", "rm", "bot", "--org", "acme"],
        &["deploy-key", "revoke", "k1", "--org", "acme"],
        &["access-token", "revoke", "t1"],
        &["sources", "delete", "s", "--org", "acme"],
        &[
            "sources",
            "destinations",
            "delete",
            "abcd1234",
            "--org",
            "acme",
        ],
        &["group", "remove", "ops", "--org", "acme"],
    ] {
        let http = server(vec![]);
        let (code, _, err) = cli(args, &dir, &http);
        assert_eq!(code, 2, "{args:?}: {err}");
        assert!(err.contains("--yes"), "{args:?}: {err}");
        assert_eq!(http.sent(), 0, "{args:?}");

        let declined = Ask {
            answer: Some(false),
            asked: Cell::new(0),
        };
        let (code, _, _) = cli_with(args, &dir, &http, &declined, None);
        assert_eq!(
            (code, declined.asked.get(), http.sent()),
            (1, 1, 0),
            "{args:?}"
        );
    }
}

/// The Table API's answer to a plan for another org than the bound one (P13.7 A4-D10).
const BOUND: &str = r#"{"code":"instance_bound","message":"instance_bound: acme","hint":"This installation serves org `acme`. Running more orgs needs stair Enterprise."}"#;

const SERVES_ACME: &str = r#"{"single_org":true,"org":"acme"}"#;
const MULTI_ORG: &str = r#"{"single_org":false,"org":null}"#;
const NO_ORGS: &str = r#"{"orgs":[]}"#;

fn paths(http: &Fake) -> Vec<String> {
    let seen = http.seen.borrow();
    seen.iter().map(|r| r.url.path().to_owned()).collect()
}

#[test]
fn single_org_plan_and_apply_new_print_the_refusal_and_exit_1() {
    for verb in [&["diff", "--new"][..], &["apply", "--new", "--yes"][..]] {
        let dir = dir(&format!("bound-{}", verb[0]));
        fs::create_dir_all(dir.join(".stair")).unwrap();
        fs::write(file_of(&dir, "org"), "beta\n").unwrap();
        fs::write(file_of(&dir, "beta.json"), "{}").unwrap();
        let http = server(vec![reply(409, None, BOUND)]);

        let args: Vec<&str> = ["config"].iter().chain(verb).copied().collect();
        let (code, out, err) = cli(&args, &dir, &http);

        assert_eq!((code, out.as_str()), (1, ""), "{verb:?}");
        assert!(err.contains("instance_bound"), "{err}");
        assert!(
            err.contains("hint: This installation serves org `acme`."),
            "{err}"
        );
        assert_eq!(paths(&http), ["/v1/orgs/beta/plan"]);
        assert!(!file_of(&dir, "beta.json.revision").exists());
    }
}

#[test]
fn single_org_switching_to_another_org_names_the_served_one() {
    for args in [
        &["link", "beta"][..],
        &["config", "apply", "--new", "--project", "beta"][..],
    ] {
        let dir = dir(&format!("switch-bound-{}", args[0]));
        // The list, `whoami` on beta, then the instance.
        let http = server(vec![
            reply(200, None, NO_ORGS),
            reply(404, None, "{}"),
            reply(200, None, SERVES_ACME),
        ]);

        let (code, out, err) = cli(args, &dir, &http);

        assert_eq!((code, out.as_str()), (1, ""), "{args:?}");
        assert_eq!(
            err,
            "instance_bound: This installation serves org `acme`. Running more orgs needs stair Enterprise.\n"
        );
        assert_eq!(paths(&http)[2], "/v1/instance");
        assert!(!file_of(&dir, "org").exists());
    }
}

#[test]
fn single_org_false_keeps_the_unknown_project_refusal() {
    let dir = dir("switch-multi");
    let http = server(vec![
        reply(200, None, NO_ORGS),
        reply(404, None, "{}"),
        reply(200, None, MULTI_ORG),
    ]);

    let (code, _, err) = cli(&["link", "beta"], &dir, &http);

    assert_eq!(code, 1);
    assert!(err.starts_with("no project `beta`"), "{err}");
}

#[test]
fn single_org_is_the_default_when_no_org_is_named() {
    let dir = dir("served");
    let http = server(vec![
        reply(200, None, SERVES_ACME),
        reply(200, Some("\"sha256:r\""), "{}"),
    ]);

    let (code, _, err) = cli(&["config", "pull"], &dir, &http);

    assert_eq!(code, 0, "{err}");
    assert_eq!(paths(&http), ["/v1/instance", "/v1/orgs/acme/config"]);
    assert_eq!(read(file_of(&dir, "acme.json")), "{}");
    // A read of the config links nothing: the server is asked again next time.
    assert!(!file_of(&dir, "org").exists());
}

#[test]
fn single_org_is_asked_once_and_names_the_written_project() {
    let dir = dir("served-write");
    let http = server(vec![reply(200, None, SERVES_ACME)]);

    let (code, _, err) = cli(&["deploy-key", "create", "ci"], &dir, &http);

    assert!(err.contains("project: acme"), "{code}: {err}");
    assert_eq!(paths(&http), ["/v1/instance", "/v1/orgs/acme/deploy-keys"]);
}

#[test]
fn single_org_is_not_asked_when_an_org_is_named() {
    let dir = dir("served-named");
    fs::create_dir_all(dir.join(".stair")).unwrap();
    fs::write(file_of(&dir, "org"), "linked\n").unwrap();
    for (args, org_env, path) in [
        (&["whoami"][..], None, "/v1/orgs/linked/whoami"),
        (&["whoami"][..], Some("envorg"), "/v1/orgs/envorg/whoami"),
        (&["whoami", "--org", "arg"][..], None, "/v1/orgs/arg/whoami"),
    ] {
        let http = server(vec![]);

        cli_with(args, &dir, &http, &no_terminal(), org_env);

        assert_eq!(paths(&http), [path]);
    }
}

#[test]
fn single_org_without_a_usable_answer_the_org_is_still_required() {
    for (name, answer) in [
        ("multi", reply(200, None, MULTI_ORG)),
        (
            "unbound",
            reply(200, None, r#"{"single_org":true,"org":null}"#),
        ),
        // A project token (P17.4) and a deploy key (P19.3) are refused.
        ("refused", reply(403, None, "{}")),
        ("older", reply(404, None, "")),
        (
            "path",
            reply(200, None, r#"{"single_org":true,"org":"../x"}"#),
        ),
    ] {
        let dir = dir(&format!("unserved-{name}"));
        let http = server(vec![answer]);

        let (code, _, err) = cli(&["config", "pull"], &dir, &http);

        assert_eq!(code, 2, "{name}");
        assert!(err.starts_with("no project:"), "{name}: {err}");
        assert_eq!(paths(&http), ["/v1/instance"], "{name}");
    }
}

#[test]
fn whoami_with_no_project_names_the_caller_and_the_projects() {
    let dir = dir("whoami-no-project");
    let http = server(vec![
        reply(200, None, MULTI_ORG),
        reply(200, None, r#"{"principal":"user:ana","superadmin":false}"#),
        reply(200, None, r#"{"orgs":[]}"#),
    ]);
    let (code, out, err) = cli(&["whoami"], &dir, &http);
    assert_eq!(code, 0, "{err}");
    let body: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(body["principal"], "user:ana");
    assert_eq!(body["organization"], serde_json::Value::Null);
    assert_eq!(body["projects"], serde_json::json!([]));
    assert_eq!(paths(&http)[..2], ["/v1/instance", "/v1/whoami"]);
}

#[test]
fn an_empty_project_list_says_who_asked() {
    let dir = dir("list-empty");
    let http = server(vec![
        reply(200, None, r#"{"orgs":[]}"#),
        reply(200, None, r#"{"principal":"user:ana"}"#),
    ]);
    let (code, _, err) = cli(&["project", "list"], &dir, &http);
    assert_eq!(code, 0, "{err}");
    assert!(err.contains("signed in as user:ana"), "{err}");
    assert!(err.contains("organization: none"), "{err}");
}

#[test]
fn project_list_keeps_a_current_project_the_server_answers_for() {
    let dir = dir("list-current");
    let http = server(vec![reply(200, None, r#"{"orgs":[]}"#)]);
    let (code, out, err) = cli_with(
        &["project", "list"],
        &dir,
        &http,
        &no_terminal(),
        Some("elsewhere"),
    );
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("elsewhere"), "{out}");
}

#[test]
fn describe_of_a_function_shows_its_arguments() {
    let dir = dir("describe-function");
    let missing = r#"{"code":"not_found","message":"The table was not found."}"#;
    let list = r#"[{"name":"log_outreach","params":[{"name":"lead","type":"text","has_default":false}],"returns":{"kind":"void"},"volatility":"volatile"}]"#;
    let http = server(vec![
        reply(404, None, missing),
        reply(200, None, list),
        reply(200, None, "[]"),
    ]);
    let (code, out, err) = cli_with(
        &["describe", "log_outreach", "--output", "csv"],
        &dir,
        &http,
        &no_terminal(),
        Some("acme"),
    );
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("lead,text,no"), "{out}");
}
