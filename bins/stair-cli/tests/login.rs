// SPDX-License-Identifier: Apache-2.0
//! `login`, `use`, `projects` and `--project`: one sign-in, then a project named by a person.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fs;
use std::path::PathBuf;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use stair_cli::device::Issuer;
use stair_cli::login::{Person, SignIn};
use stair_cli::profile::{self, Profile};
use stair_cli::project::Project;
use stair_cli::{Console, Http, HttpReply, HttpRequest, run};

const TWO: &str = r#"{"orgs":[{"org_id":"ordersid","name":"My Orders"},{"org_id":"statsid","name":"analytics"}]}"#;

/// Answers the org list with `list` and `?creator=me` with `own`; every `whoami` is 200.
struct Server {
    list: (u16, String),
    own: String,
    /// Project ids whose `whoami` is 404.
    gone: Vec<&'static str>,
    seen: RefCell<Vec<HttpRequest>>,
}

impl Server {
    fn listing(list: &str) -> Self {
        Self::answering(200, list)
    }

    fn answering(status: u16, list: &str) -> Self {
        Self {
            list: (status, list.to_owned()),
            own: r#"{"orgs":[]}"#.to_owned(),
            gone: Vec::new(),
            seen: RefCell::default(),
        }
    }

    /// Each request as `path?query`.
    fn asked(&self) -> Vec<String> {
        self.seen
            .borrow()
            .iter()
            .map(|r| match r.url.query() {
                Some(query) => format!("{}?{query}", r.url.path()),
                None => r.url.path().to_owned(),
            })
            .collect()
    }
}

impl Http for Server {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        let (status, body) = match (r.url.path(), r.url.query()) {
            ("/v1/login-config", _) => (404, String::new()),
            ("/v1/orgs", Some("creator=me")) => (200, self.own.clone()),
            ("/v1/orgs", _) => self.list.clone(),
            (path, _) => {
                let gone = |id: &&str| path == format!("/v1/orgs/{id}/whoami");
                let status = if self.gone.iter().any(gone) { 404 } else { 200 };
                (status, "{}".to_owned())
            }
        };
        self.seen.borrow_mut().push(r);
        Ok(HttpReply {
            status,
            etag: None,
            body,
        })
    }
}

/// The issuer's replies in order; an empty script means no sign-in may happen.
#[derive(Default)]
struct Script(RefCell<VecDeque<String>>);

impl Issuer for Script {
    fn post_form(&self, url: &str, _: &[(&str, &str)]) -> Result<(u16, String), String> {
        let reply = self.0.borrow_mut().pop_front();
        Ok((
            200,
            reply.unwrap_or_else(|| panic!("unexpected sign-in at {url}")),
        ))
    }
}

#[derive(Default)]
struct Keyboard {
    interactive: bool,
    answers: RefCell<VecDeque<&'static str>>,
    said: RefCell<Vec<String>>,
}

impl Keyboard {
    fn typing(answers: &[&'static str]) -> Self {
        Self {
            interactive: true,
            answers: RefCell::new(answers.iter().copied().collect()),
            said: RefCell::default(),
        }
    }

    fn heard(&self) -> String {
        self.said.borrow().join("\n")
    }
}

impl Person for Keyboard {
    fn interactive(&self) -> bool {
        self.interactive
    }

    fn ask(&self, prompt: &str) -> String {
        self.said.borrow_mut().push(prompt.to_owned());
        let answer = self.answers.borrow_mut().pop_front();
        answer
            .unwrap_or_else(|| panic!("unexpected question: {prompt}"))
            .to_owned()
    }

    fn ask_secret(&self, prompt: &str) -> String {
        self.ask(prompt)
    }

    /// The typed answer is the row's number; blank is Enter on the highlighted row.
    fn select(
        &self,
        prompt: &str,
        items: &[(String, String)],
        initial: Option<usize>,
    ) -> Option<usize> {
        for (label, hint) in items {
            self.say(format!("{label} {hint}").trim_end());
        }
        match self.ask(prompt).as_str() {
            "" => Some(initial.unwrap_or(0)),
            typed => typed.parse::<usize>().ok()?.checked_sub(1),
        }
    }

    fn say(&self, line: &str) {
        self.said.borrow_mut().push(line.to_owned());
    }

    fn print(&self, line: &str) {
        self.say(line);
    }

    fn open_browser(&self, _: &str) {}
}

struct NoTerminal;

impl Console for NoTerminal {
    fn confirm(&self, _: &str) -> Option<bool> {
        None
    }
}

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stair-login-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn words(list: &[&str]) -> Vec<String> {
    list.iter().map(|word| (*word).to_owned()).collect()
}

/// A saved login on `http://host` whose project is `ordersid`.
fn logged_in(dir: &std::path::Path) {
    let saved = Profile {
        url: "http://host".into(),
        token: "saved-token".into(),
        token_command: None,
        device: None,
        project: Some(Project {
            id: "ordersid".into(),
            name: Some("My Orders".into()),
        }),
    };
    profile::save(dir, "default", &saved).unwrap();
}

fn saved_project(dir: &std::path::Path) -> Option<String> {
    let (_, saved) = profile::load(dir, None).unwrap()?;
    Some(saved.project?.id)
}

fn login(dir: &std::path::Path, args: &[&str], http: &Server, keyboard: &Keyboard) -> i32 {
    login_with(dir, args, http, keyboard, &Script::default())
}

fn login_with(
    dir: &std::path::Path,
    args: &[&str],
    http: &Server,
    keyboard: &Keyboard,
    issuer: &Script,
) -> i32 {
    let sign_in = SignIn {
        env: &|_| None,
        config_dir: dir,
        folder: dir,
        http,
        issuer,
        person: keyboard,
        json: false,
    };
    sign_in.login(&words(args), "default")
}

#[test]
fn login_by_name_switches_project_without_signing_in_again() {
    let d = dir("switch");
    logged_in(&d);
    let http = Server::listing(TWO);
    let keyboard = Keyboard::default();
    assert_eq!(
        login(&d, &["Analytics"], &http, &keyboard),
        0,
        "{}",
        keyboard.heard()
    );
    assert_eq!(saved_project(&d).as_deref(), Some("statsid"));
    assert!(
        keyboard.heard().contains("project analytics"),
        "{}",
        keyboard.heard()
    );
    assert_eq!(http.asked(), ["/v1/orgs"]);
}

#[test]
fn a_saved_token_never_goes_to_another_server() {
    let d = dir("other-server");
    logged_in(&d);
    let http = Server::listing(TWO);
    login(
        &d,
        &["--url", "http://elsewhere"],
        &http,
        &Keyboard::default(),
    );
    let seen = http.seen.borrow();
    assert!(!seen.is_empty());
    assert!(seen.iter().all(|r| r.bearer != "saved-token"));
}

#[test]
fn a_shared_name_is_refused_with_both_ids() {
    let d = dir("shared-name");
    logged_in(&d);
    let http = Server::listing(
        r#"{"orgs":[{"org_id":"aaa","name":"crm"},{"org_id":"bbb","name":"crm"}]}"#,
    );
    let keyboard = Keyboard::default();
    assert_eq!(login(&d, &["crm"], &http, &keyboard), 1);
    assert!(
        keyboard.heard().contains("aaa, bbb"),
        "{}",
        keyboard.heard()
    );
    assert_eq!(saved_project(&d).as_deref(), Some("ordersid"));
}

#[test]
fn the_picker_takes_a_number_and_enter_keeps_the_current_project() {
    let d = dir("picker");
    logged_in(&d);
    let keyboard = Keyboard::typing(&[""]);
    assert_eq!(login(&d, &[], &Server::listing(TWO), &keyboard), 0);
    assert_eq!(saved_project(&d).as_deref(), Some("ordersid"));

    // Sorted by name: analytics, My Orders.
    let keyboard = Keyboard::typing(&["1"]);
    assert_eq!(login(&d, &[], &Server::listing(TWO), &keyboard), 0);
    assert_eq!(saved_project(&d).as_deref(), Some("statsid"));

    // A cancelled pick (the fake: a row that is not there) changes nothing.
    let keyboard = Keyboard::typing(&["9"]);
    assert_eq!(login(&d, &[], &Server::listing(TWO), &keyboard), 1);
    assert_eq!(saved_project(&d).as_deref(), Some("statsid"));
}

/// A device sign-in in organization `wos_1`.
fn device_replies() -> Script {
    let claims = URL_SAFE_NO_PAD.encode(r#"{"org_id":"wos_1"}"#);
    let token =
        format!(r#"{{"access_token":"h.{claims}.s","refresh_token":"r","expires_in":3600}}"#);
    let start = r#"{"device_code":"dc","verification_uri_complete":"https://i/d?c=1"}"#;
    Script(RefCell::new([start.to_owned(), token].into()))
}

const DEVICE: [&str; 8] = [
    "--url",
    "http://host",
    "--device-url",
    "https://i/d",
    "--token-url",
    "https://i/t",
    "--client-id",
    "c",
];

#[test]
fn a_device_sign_in_lists_its_organization_and_the_persons_own_projects() {
    let d = dir("device");
    let mut http = Server::listing(TWO);
    http.own =
        r#"{"orgs":[{"org_id":"mine","name":"side"},{"org_id":"statsid","name":"analytics"}]}"#
            .to_owned();
    let args: Vec<&str> = DEVICE.into_iter().chain(["side"]).collect();
    let keyboard = Keyboard::default();
    let code = login_with(&d, &args, &http, &keyboard, &device_replies());
    assert_eq!(code, 0, "{}", keyboard.heard());
    assert_eq!(saved_project(&d).as_deref(), Some("mine"));
    assert_eq!(
        http.asked(),
        [
            "/v1/orgs?organization=wos_1",
            "/v1/orgs?creator=me",
            "/v1/orgs/mine/whoami"
        ]
    );
}

#[test]
fn a_mistyped_name_keeps_the_browser_sign_in() {
    let d = dir("typo");
    let args: Vec<&str> = DEVICE.into_iter().chain(["no such"]).collect();
    let keyboard = Keyboard::default();
    let code = login_with(
        &d,
        &args,
        &Server::listing(TWO),
        &keyboard,
        &device_replies(),
    );
    assert_eq!(code, 1);
    assert!(
        keyboard.heard().contains("stair project list"),
        "{}",
        keyboard.heard()
    );
    let (_, saved) = profile::load(&d, None).unwrap().unwrap();
    assert!(saved.device.is_some() && saved.project.is_none());
}

#[test]
fn a_token_that_lists_nothing_logs_in_by_project_id() {
    let d = dir("agent");
    let http = Server::answering(401, "{}");
    let keyboard = Keyboard::typing(&["agent-token"]);
    let args = ["acme", "--url", "http://host", "--token-stdin"];
    assert_eq!(
        login(&d, &args, &http, &keyboard),
        0,
        "{}",
        keyboard.heard()
    );
    assert_eq!(saved_project(&d).as_deref(), Some("acme"));
}

#[test]
fn use_takes_a_name() {
    let d = dir("use");
    logged_in(&d);
    let http = Server::listing(TWO);
    let keyboard = Keyboard::default();
    let sign_in = SignIn {
        env: &|_| None,
        config_dir: &d,
        folder: &d,
        http: &http,
        issuer: &Script::default(),
        person: &keyboard,
        json: false,
    };
    let saved = profile::load(&d, None).unwrap();
    assert_eq!(sign_in.use_project(&words(&["analytics"]), saved), 0);
    assert_eq!(saved_project(&d).as_deref(), Some("statsid"));
}

fn stair(args: &[&str], http: &Server) -> (i32, String, String) {
    let args: Vec<String> = words(&["stair"]).into_iter().chain(words(args)).collect();
    let env = |key: &str| match key {
        "STAIR_URL" => Some("http://host".to_owned()),
        "STAIR_TOKEN" => Some("tok".to_owned()),
        "STAIR_ORG" => Some("ordersid".to_owned()),
        _ => None,
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        &args,
        &env,
        &dir("run"),
        &mut out,
        &mut err,
        http,
        &NoTerminal,
    );
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    (code, text(out), text(err))
}

#[test]
fn project_flag_takes_a_name_and_beats_the_chosen_project() {
    let http = Server::listing(TWO);
    let (code, _, err) = stair(&["whoami", "--project", "analytics"], &http);
    assert_eq!(code, 0, "{err}");
    assert_eq!(http.asked(), ["/v1/orgs", "/v1/orgs/statsid/whoami"]);

    let (code, _, err) = stair(&["whoami", "--project", "x", "--org", "y"], &http);
    assert_eq!(code, 2, "{err}");
}

#[test]
fn projects_marks_the_current_one() {
    let (code, out, err) = stair(&["project", "list"], &Server::listing(TWO));
    assert_eq!(code, 0, "{err}");
    let current = out.lines().find(|line| line.contains("ordersid")).unwrap();
    assert!(
        current.contains("My Orders") && current.ends_with('*'),
        "{out}"
    );
}

#[test]
fn version_is_printed_without_a_server() {
    let http = Server::listing(TWO);
    for flag in ["--version", "-V", "version"] {
        let (code, out, _) = stair(&[flag], &http);
        assert_eq!(
            (code, out),
            (0, format!("stair {}\n", env!("CARGO_PKG_VERSION")))
        );
    }
    assert!(http.asked().is_empty());
}

#[test]
fn a_member_role_for_a_group_says_what_to_grant_instead() {
    let http = Server::listing(TWO);
    let (code, _, err) = stair(&["access", "member", "set", "group:eng", "member"], &http);
    assert_eq!(code, 2);
    assert!(
        err.contains("access dataset set <dataset> group:eng"),
        "{err}"
    );
    assert!(http.asked().is_empty());
}

#[test]
fn the_only_listed_project_does_not_replace_one_that_is_unavailable() {
    let d = dir("unavailable");
    logged_in(&d);
    let list = r#"{"orgs":[{"org_id":"statsid","name":"analytics"}],"unavailable":["ordersid"]}"#;
    assert_eq!(
        login(&d, &[], &Server::listing(list), &Keyboard::default()),
        0
    );
    assert_eq!(saved_project(&d).as_deref(), Some("ordersid"));
}

#[test]
fn a_deleted_project_is_dropped_and_no_other_takes_its_place() {
    let d = dir("deleted");
    logged_in(&d);
    let mut http = Server::listing(r#"{"orgs":[{"org_id":"statsid","name":"analytics"}]}"#);
    http.gone = vec!["ordersid"];
    let keyboard = Keyboard::default();
    assert_eq!(login(&d, &[], &http, &keyboard), 0, "{}", keyboard.heard());
    assert_eq!(saved_project(&d), None);
}

#[test]
fn a_failing_token_command_keeps_the_saved_login() {
    let d = dir("command");
    let saved = Profile {
        url: "http://host".into(),
        token: String::new(),
        token_command: Some("false".into()),
        device: None,
        project: None,
    };
    profile::save(&d, "default", &saved).unwrap();
    let http = Server::listing(TWO);
    assert_eq!(login(&d, &["analytics"], &http, &Keyboard::default()), 1);
    let (_, kept) = profile::load(&d, None).unwrap().unwrap();
    assert_eq!(kept.token_command.as_deref(), Some("false"));
}

#[test]
fn switching_project_keeps_the_saved_login_when_a_token_is_exported() {
    let d = dir("exported");
    logged_in(&d);
    let http = Server::listing(TWO);
    let keyboard = Keyboard::default();
    let sign_in = SignIn {
        env: &|key| (key == "STAIR_TOKEN").then(|| "agent-token".to_owned()),
        config_dir: &d,
        folder: &d,
        http: &http,
        issuer: &Script::default(),
        person: &keyboard,
        json: false,
    };
    assert_eq!(sign_in.login(&words(&["analytics"]), "default"), 0);
    let (_, kept) = profile::load(&d, None).unwrap().unwrap();
    assert_eq!(kept.token, "saved-token");
    assert!(!keyboard.heard().contains("agent-token"));
}

#[test]
fn a_project_flag_never_contradicts_the_project_argument() {
    let http = Server::listing(TWO);
    let args = [
        "project",
        "delete",
        "ordersid",
        "--yes",
        "--project",
        "analytics",
    ];
    let (code, _, err) = stair(&args, &http);
    assert_eq!(code, 2, "{err}");
    assert_eq!(http.asked(), ["/v1/orgs"]);
}
