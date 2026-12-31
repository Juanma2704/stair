// SPDX-License-Identifier: Apache-2.0
//! V50: token sources, the token command, the login check and the access requests. The `Http`
//! trait fakes the Table API; a token command is a small shell script in a temp directory.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};

use stair_cli::device::Issuer;
use stair_cli::profile::{self, Profile, Source};
use stair_cli::project::Project;
use stair_cli::{Console, Http, HttpReply, HttpRequest, Method, Reauth, run};

struct Fake {
    statuses: RefCell<VecDeque<u16>>,
    seen: RefCell<Vec<HttpRequest>>,
    body: String,
    /// Answered in order before `body` repeats.
    bodies: RefCell<VecDeque<String>>,
}

impl Http for Fake {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        self.seen.borrow_mut().push(r);
        let status = self.statuses.borrow_mut().pop_front().unwrap_or(200);
        Ok(HttpReply {
            status,
            etag: None,
            body: self
                .bodies
                .borrow_mut()
                .pop_front()
                .unwrap_or_else(|| self.body.clone()),
        })
    }
}

fn server(statuses: &[u16]) -> Fake {
    Fake {
        statuses: RefCell::new(statuses.iter().copied().collect()),
        seen: RefCell::default(),
        body: "{}".into(),
        bodies: RefCell::default(),
    }
}

struct NoIssuer;

impl Issuer for NoIssuer {
    fn post_form(&self, _: &str, _: &[(&str, &str)]) -> Result<(u16, String), String> {
        panic!("no issuer call expected");
    }
}

struct NoTerminal;

impl Console for NoTerminal {
    fn confirm(&self, _question: &str) -> Option<bool> {
        None
    }
}

fn dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("stair-token-{}-{name}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// A script that prints each line of `lines` on one run, in order, then exits 0.
fn script(dir: &Path, lines: &[&str]) -> String {
    let path = dir.join("cmd.sh");
    let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
    fs::write(dir.join("lines"), body).unwrap();
    fs::write(
        &path,
        "#!/bin/sh\nd=$(dirname \"$0\")\nn=$(cat \"$d/n\" 2>/dev/null || echo 0)\nn=$((n+1))\n\
         echo $n > \"$d/n\"\nsed -n \"${n}p\" \"$d/lines\"\n",
    )
    .unwrap();
    format!("sh {}", path.display())
}

fn profile_with(token: &str, command: Option<&str>) -> Profile {
    Profile {
        url: "http://host".into(),
        token: token.into(),
        token_command: command.map(str::to_owned),
        device: None,
        project: Some(Project {
            id: "acme".into(),
            name: None,
        }),
    }
}

fn token_of(source: &Source) -> Result<Option<String>, String> {
    source.token(&NoIssuer)
}

#[test]
fn token_source_order_is_env_token_env_command_profile_command_profile_token() {
    let d = dir("order");
    let env_cmd = script(&d, &["from-env-command"]);
    let saved = profile_with("saved", Some("echo from-profile-command"));
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |key: &str| {
            pairs
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, v)| (*v).to_owned())
        }
    };
    let both = [
        ("STAIR_TOKEN", "from-env"),
        ("STAIR_TOKEN_COMMAND", "false"),
    ];
    let source = profile::source(
        &env(Box::leak(Box::new(both))),
        Some(("p", &saved)),
        Path::new("."),
    );
    assert_eq!(token_of(&source), Ok(Some("from-env".into())));

    let command = [(
        "STAIR_TOKEN_COMMAND",
        Box::leak(env_cmd.into_boxed_str()) as &str,
    )];
    let source = profile::source(
        &env(Box::leak(Box::new(command))),
        Some(("p", &saved)),
        Path::new("."),
    );
    assert_eq!(token_of(&source), Ok(Some("from-env-command".into())));

    let source = profile::source(&env(&[]), Some(("p", &saved)), Path::new("."));
    assert_eq!(token_of(&source), Ok(Some("from-profile-command".into())));

    let source = profile::source(
        &env(&[]),
        Some(("p", &profile_with("saved", None))),
        Path::new("."),
    );
    assert_eq!(token_of(&source), Ok(Some("saved".into())));

    assert_eq!(
        token_of(&profile::source(&env(&[]), None, Path::new("."))),
        Ok(None)
    );
}

#[test]
fn token_command_that_fails_sends_nothing_and_shows_its_stderr() {
    let http = server(&[]);
    for command in ["echo boom >&2; exit 3", "true", "printf 'a\\nb\\n'"] {
        let saved = profile_with("", Some(command));
        let source = profile::source(&|_: &str| None, Some(("p", &saved)), Path::new("."));
        let reason = source.token(&NoIssuer).unwrap_err();
        assert!(!reason.is_empty());
        if command.starts_with("echo") {
            assert_eq!(reason, "boom");
        }
    }
    assert!(http.seen.borrow().is_empty());
}

#[test]
fn token_command_401_reruns_once_and_retries_once() {
    let d = dir("retry");
    let command = script(&d, &["first", "second", "third"]);
    let first = profile::run_command(&command).unwrap();
    let http = server(&[401, 200]);
    let source = Source::Command(command.clone());
    let reauth = Reauth {
        inner: &http,
        source: &source,
        issuer: &NoIssuer,
    };
    let request = request_with(&first);
    assert_eq!(reauth.send(request).unwrap().status, 200);
    let bearers: Vec<String> = http
        .seen
        .borrow()
        .iter()
        .map(|r| r.bearer.clone())
        .collect();
    assert_eq!(bearers, ["first", "second"]);

    let http = server(&[401, 401, 200]);
    let source = Source::Command(command.clone());
    let reauth = Reauth {
        inner: &http,
        source: &source,
        issuer: &NoIssuer,
    };
    assert_eq!(reauth.send(request_with("x")).unwrap().status, 401);
    assert_eq!(http.seen.borrow().len(), 2);
}

#[test]
fn token_static_401_is_not_retried() {
    let http = server(&[401, 200]);
    let source = Source::Token("x".into());
    let reauth = Reauth {
        inner: &http,
        source: &source,
        issuer: &NoIssuer,
    };
    assert_eq!(reauth.send(request_with("x")).unwrap().status, 401);
    assert_eq!(http.seen.borrow().len(), 1);
}

fn request_with(bearer: &str) -> HttpRequest {
    HttpRequest {
        method: Method::GET,
        url: "http://host/v1/orgs/acme/tables".parse().unwrap(),
        bearer: bearer.into(),
        by: String::new(),
        precondition: None,
        body: None,
    }
}

#[cfg(unix)]
#[test]
fn token_command_profile_is_saved_0600_and_round_trips() {
    use std::os::unix::fs::PermissionsExt;
    let d = dir("mode");
    profile::save(&d, "p", &profile_with("", Some("print-token"))).unwrap();
    let mode = fs::metadata(d.join(profile::FILE))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);
    let (_, loaded) = profile::load(&d, Some("p")).unwrap().unwrap();
    assert_eq!(loaded.token_command.as_deref(), Some("print-token"));
    assert!(profile::remove(&d, "p").unwrap());
    assert!(
        !fs::read_to_string(d.join(profile::FILE))
            .unwrap()
            .contains("print-token")
    );
}

#[test]
fn token_login_check_calls_whoami_on_the_chosen_org() {
    let http = server(&[200]);
    profile::check("http://host", "tok", "acme", &http).unwrap();
    let seen = http.seen.borrow();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, Method::GET);
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/whoami");
    assert_eq!(seen[0].bearer, "tok");
    drop(seen);
    assert!(profile::check("http://host", "tok", "acme", &server(&[401])).is_err());
}

fn access(args: &[&str]) -> (i32, Fake) {
    let args: Vec<&str> = ["access"].into_iter().chain(args.iter().copied()).collect();
    let (code, http, _, _) = stair(&args, server(&[]));
    (code, http)
}

/// Runs `stair <args>` against `http`; returns the exit code, the server, stdout and stderr.
fn stair(args: &[&str], http: Fake) -> (i32, Fake, String, String) {
    stair_with("tok", args, http)
}

/// [`stair`] with `bearer` as `STAIR_TOKEN`.
fn stair_with(bearer: &str, args: &[&str], http: Fake) -> (i32, Fake, String, String) {
    let args: Vec<String> = ["stair"]
        .into_iter()
        .chain(args.iter().copied())
        .map(str::to_owned)
        .collect();
    let env = |key: &str| match key {
        "STAIR_URL" => Some("http://host:8080".to_owned()),
        "STAIR_TOKEN" => Some(bearer.to_owned()),
        _ => None,
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run(
        &args,
        &env,
        &dir("access"),
        &mut out,
        &mut err,
        &http,
        &NoTerminal,
    );
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
    (code, http, text(out), text(err))
}

#[test]
fn token_access_requests_have_the_d8_shapes() {
    let cases: [(&[&str], Method, &str, Option<&str>); 5] = [
        (
            &["member", "set", "u_1", "admin", "--org", "acme"],
            Method::PUT,
            "/v1/orgs/acme/members/u_1",
            Some(r#"{"role":"admin"}"#),
        ),
        (
            &["member", "remove", "u_1", "--org", "acme"],
            Method::DELETE,
            "/v1/orgs/acme/members/u_1",
            None,
        ),
        (
            &["table", "set", "orders", "u_1", "reader", "--org", "acme"],
            Method::PUT,
            "/v1/orgs/acme/access/tables/orders/u_1",
            Some(r#"{"right":"reader"}"#),
        ),
        (
            &["function", "set", "f", "u_1", "writer", "--org", "acme"],
            Method::PUT,
            "/v1/orgs/acme/access/functions/f/u_1",
            Some(r#"{"right":"writer"}"#),
        ),
        (
            &["function", "remove", "f", "u_1", "--org", "acme"],
            Method::DELETE,
            "/v1/orgs/acme/access/functions/f/u_1",
            None,
        ),
    ];
    for (args, method, path, body) in cases {
        let (code, http) = access(args);
        assert_eq!(code, 0, "{args:?}");
        let seen = http.seen.borrow();
        assert_eq!(seen[0].method, method);
        assert_eq!(seen[0].url.path(), path);
        assert_eq!(seen[0].body.as_deref(), body);
    }
}

#[test]
fn token_access_bad_words_send_nothing() {
    let (code, http) = access(&["member", "grant", "u_1"]);
    assert_eq!(code, 2);
    assert!(http.seen.borrow().is_empty());
}

/// V48: each kernel verb sends the program's method, path and body; a write prints `ok`, a list
/// prints the server's body.
#[test]
fn token_kernel_verbs_send_the_program_routes() {
    let cases: [(&[&str], Method, &str, Option<&str>); 19] = [
        (
            &[
                "access", "member", "set", "u_1", "member", "--group", "writers",
            ],
            Method::PUT,
            "/v1/orgs/acme/members/u_1",
            Some(r#"{"role":"member","group":"writers"}"#),
        ),
        (
            &["access", "org", "set", "group:ops", "reader"],
            Method::PUT,
            "/v1/orgs/acme/access/org/group:ops",
            Some(r#"{"right":"reader"}"#),
        ),
        (
            &["access", "org", "remove", "group:ops"],
            Method::DELETE,
            "/v1/orgs/acme/access/org/group:ops",
            None,
        ),
        (
            &["access", "dataset", "set", "sales", "user:a", "writer"],
            Method::PUT,
            "/v1/orgs/acme/access/datasets/sales/user:a",
            Some(r#"{"right":"writer"}"#),
        ),
        (
            &["access", "dataset", "remove", "sales", "user:a"],
            Method::DELETE,
            "/v1/orgs/acme/access/datasets/sales/user:a",
            None,
        ),
        (
            &["group", "create", "ops"],
            Method::PUT,
            "/v1/orgs/acme/groups/ops",
            None,
        ),
        (
            &["group", "remove", "ops", "--yes"],
            Method::DELETE,
            "/v1/orgs/acme/groups/ops",
            None,
        ),
        (
            &["group", "add-member", "ops", "user:bob"],
            Method::PUT,
            "/v1/orgs/acme/groups/ops/members/user:bob",
            None,
        ),
        (
            &["group", "remove-member", "ops", "user:bob"],
            Method::DELETE,
            "/v1/orgs/acme/groups/ops/members/user:bob",
            None,
        ),
        (
            &["group", "list"],
            Method::GET,
            "/v1/orgs/acme/groups",
            None,
        ),
        (
            &["group", "list", "ops"],
            Method::GET,
            "/v1/orgs/acme/groups/ops/members",
            None,
        ),
        (
            &["token", "secrets", "bot"],
            Method::GET,
            "/v1/orgs/acme/api-keys/bot/secrets",
            None,
        ),
        (
            &["token", "access", "bot"],
            Method::GET,
            "/v1/orgs/acme/api-keys/bot/access",
            None,
        ),
        (
            &["token", "keys"],
            Method::GET,
            "/v1/orgs/acme/api-keys",
            None,
        ),
        (
            &["token", "remove", "bot", "--yes"],
            Method::DELETE,
            "/v1/orgs/acme/members/service:bot",
            None,
        ),
        (&["settings"], Method::GET, "/v1/orgs/acme/settings", None),
        (
            &["settings", "key-limit", "3"],
            Method::PUT,
            "/v1/orgs/acme/settings/key-limit",
            Some(r#"{"key_limit":3}"#),
        ),
        (
            &["settings", "key-limit", "0"],
            Method::PUT,
            "/v1/orgs/acme/settings/key-limit",
            Some(r#"{"key_limit":0}"#),
        ),
        (
            &["settings", "mcp", "off"],
            Method::PUT,
            "/v1/orgs/acme/settings/mcp",
            Some(r#"{"mcp":"off"}"#),
        ),
    ];
    for (args, method, path, body) in cases {
        let args: Vec<&str> = args.iter().copied().chain(["--org", "acme"]).collect();
        let (code, http, out, _) = stair(&args, server(&[]));
        assert_eq!(code, 0, "{args:?}");
        let seen = http.seen.borrow();
        assert_eq!(seen.len(), 1, "{args:?}");
        assert_eq!(seen[0].method, method, "{args:?}");
        assert_eq!(seen[0].url.path(), path, "{args:?}");
        assert_eq!(seen[0].body.as_deref(), body, "{args:?}");
        let printed = if method == Method::GET {
            "{}\n"
        } else {
            "ok\n"
        };
        assert_eq!(out, printed, "{args:?}");
    }
}

/// D5: `token add` sends no body and prints the new secret alone.
#[test]
fn p1310_token_add_prints_the_new_secret_alone() {
    let http = Fake {
        body: r#"{"id":"t2","token":"stair-svc.second"}"#.into(),
        ..server(&[201])
    };
    let (code, http, out, err) = stair(&["token", "add", "bot", "--org", "acme"], http);
    assert_eq!((code, out.as_str()), (0, "stair-svc.second\n"), "{err}");
    assert!(err.contains("30 seconds"), "{err}");
    let seen = http.seen.borrow();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, Method::POST);
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/api-keys/bot/secrets");
    assert_eq!(seen[0].body, None);
}

/// D1: the `agent` commands and `settings agent-limit` are gone.
#[test]
fn p1310_the_agent_commands_do_not_parse() {
    let cases: [&[&str]; 4] = [
        &["agent", "create", "bot", "--org", "acme"],
        &["agent", "list", "--org", "acme"],
        &["agent", "access", "bot", "--org", "acme"],
        &["settings", "agent-limit", "3", "--org", "acme"],
    ];
    for args in cases {
        let (code, http, out, _) = stair(args, server(&[]));
        assert_eq!(code, 2, "{args:?}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
        assert!(out.is_empty(), "{args:?}");
    }
}

/// V62: an org mint sends `{"name", "role"}`, a global one `{"name"}`; both print the token alone.
#[test]
fn token_mint_sends_the_org_or_global_route_and_prints_the_token_alone() {
    let cases: [(&[&str], &str, &str); 4] = [
        (
            &[
                "token", "create", "etl", "--role", "writer", "--org", "acme",
            ],
            "/v1/orgs/acme/service-tokens",
            r#"{"name":"etl","role":"writer"}"#,
        ),
        (
            &["token", "create", "etl", "--role", "admin", "--org", "acme"],
            "/v1/orgs/acme/service-tokens",
            r#"{"name":"etl","role":"admin"}"#,
        ),
        (
            &[
                "token", "create", "--role", "reader", "etl", "--org", "acme",
            ],
            "/v1/orgs/acme/service-tokens",
            r#"{"name":"etl","role":"reader"}"#,
        ),
        (
            &["token", "create", "ops", "--global"],
            "/v1/service-tokens",
            r#"{"name":"ops"}"#,
        ),
    ];
    for (args, path, body) in cases {
        let http = Fake {
            body: r#"{"id":"t1","token":"stair-svc.secret"}"#.into(),
            ..server(&[201])
        };
        let (code, http, out, err) = stair(args, http);
        assert_eq!(code, 0, "{args:?}");
        assert_eq!(out, "stair-svc.secret\n");
        assert!(err.contains("30 seconds"), "{err}");
        let seen = http.seen.borrow();
        assert_eq!(seen[0].method, Method::POST);
        assert_eq!(seen[0].url.path(), path);
        assert_eq!(seen[0].body.as_deref(), Some(body));
    }
}

/// V48, V62: a bad argument sends no request.
#[test]
fn token_bad_arguments_send_nothing() {
    let cases: [&[&str]; 17] = [
        &["token", "create", "etl", "--org", "acme"],
        &["token", "create", "etl", "--role", "owner", "--org", "acme"],
        &["token", "create", "etl", "--global", "--role", "reader"],
        &["token", "create", "etl", "--global", "--org", "acme"],
        &[
            "access", "member", "set", "u_1", "member", "--group", "admins",
        ],
        &[
            "access", "schema", "set", "sales", "u_1", "writer", "--org", "acme",
        ],
        &["access", "dataset", "set", "sales", "u_1"],
        &["group", "rename", "ops", "--org", "acme"],
        &["token", "create", "etl", "--role", "reader", "--read"],
        &["token", "create", "etl", "--global", "--read", "t"],
        &["token", "add", "bot", "--read", "t", "--org", "acme"],
        &["token", "remove", "bot", "--global"],
        &["token", "add", "--org", "acme"],
        &["settings", "mcp", "maybe", "--org", "acme"],
        &["settings", "key-limit", "-1", "--org", "acme"],
        &["settings", "key-limit", "x", "--org", "acme"],
        &["settings", "key-limit", "2147483648", "--org", "acme"],
    ];
    for args in cases {
        let (code, http, out, _) = stair(args, server(&[]));
        assert_eq!(code, 2, "{args:?}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
        assert!(out.is_empty(), "{args:?}");
    }

    // With no project named, the one request is the lookup of the served one (P13.7 A4-D4).
    let (code, http, out, _) = stair(&["token", "list"], server(&[]));
    assert_eq!((code, out.as_str()), (2, ""));
    let seen = http.seen.borrow();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].url.path(), "/v1/instance");
}

/// V48: `help <command>` names every new verb.
#[test]
fn token_usage_and_help_name_every_verb() {
    let text = ["access", "group", "token", "settings"]
        .map(|group| stair(&["help", group], server(&[])).2)
        .concat();
    for verb in [
        "token create",
        "--role",
        "--global",
        "access member",
        "org",
        "dataset",
        "group create",
        "add-member",
        "remove-member",
        "--read",
        "token add",
        "secrets",
        "keys",
        "access",
        "remove",
        "settings",
        "key-limit",
        "mcp on|off",
    ] {
        assert!(text.contains(verb), "{verb} missing from {text}");
    }
}

/// Answers refresh grants from a script and counts them.
struct Refresher {
    replies: RefCell<VecDeque<(u16, String)>>,
    count: RefCell<usize>,
}

impl Issuer for Refresher {
    fn post_form(&self, _: &str, _: &[(&str, &str)]) -> Result<(u16, String), String> {
        *self.count.borrow_mut() += 1;
        Ok(self.replies.borrow_mut().pop_front().expect("scripted"))
    }
}

fn device_dir(name: &str) -> PathBuf {
    let d = dir(name);
    let device = stair_cli::device::DeviceLogin {
        device_url: "https://i/device".into(),
        token_url: "https://i/token".into(),
        client_id: "cid".into(),
        refresh_token: "r0".into(),
        access_token: "a0".into(),
        expires_at: stair_cli::device::unix_now() + 3_600,
        email: None,
    };
    let saved = Profile {
        device: Some(device),
        token: String::new(),
        ..profile_with("", None)
    };
    profile::save(&d, "p", &saved).unwrap();
    d
}

#[test]
fn token_env_token_beats_a_device_profile() {
    let d = device_dir("env-beats-device");
    let (_, saved) = profile::load(&d, Some("p")).unwrap().unwrap();
    let env = |key: &str| (key == "STAIR_TOKEN").then(|| "from-env".to_owned());
    let source = profile::source(&env, Some(("p", &saved)), &d);
    assert_eq!(token_of(&source), Ok(Some("from-env".into())));
    let source = profile::source(&|_: &str| None, Some(("p", &saved)), &d);
    assert!(matches!(source, Source::Device { .. }));
}

#[test]
fn token_device_401_refreshes_once_and_retries_once() {
    let d = device_dir("device-401");
    let source = Source::Device {
        dir: d,
        name: "p".into(),
    };
    let issuer = Refresher {
        replies: RefCell::new(VecDeque::from([(
            200,
            r#"{"access_token":"a1","refresh_token":"r1","expires_in":300}"#.to_owned(),
        )])),
        count: RefCell::new(0),
    };
    let http = server(&[401, 401]);
    let reauth = Reauth {
        inner: &http,
        source: &source,
        issuer: &issuer,
    };
    assert_eq!(reauth.send(request_with("a0")).unwrap().status, 401);
    let bearers: Vec<String> = http
        .seen
        .borrow()
        .iter()
        .map(|r| r.bearer.clone())
        .collect();
    assert_eq!(bearers, ["a0", "a1"]);
    assert_eq!(*issuer.count.borrow(), 1);
}

#[test]
fn token_login_refuses_device_flags_mixed_with_other_token_sources() {
    let d = dir("mixed-flags");
    for other in [["--token-stdin", ""], ["--token-command", "true"]] {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_stair"));
        command
            .args(["login", "--url", "https://x", "--device-url", "https://i/d"])
            .args(["--token-url", "https://i/t", "--client-id", "c", other[0]])
            .env("STAIR_CONFIG_DIR", &d)
            .env_remove("STAIR_TOKEN")
            .stdin(std::process::Stdio::null());
        if !other[1].is_empty() {
            command.arg(other[1]);
        }
        let out = command.output().unwrap();
        assert_eq!(out.status.code(), Some(2), "{other:?}");
        assert!(String::from_utf8_lossy(&out.stderr).contains("cannot be mixed"));
    }
}

/// V16 (PD23): `deploy-key` sends the deploy-key routes; `mint` prints the key alone.
#[test]
fn deploy_key_verbs_send_the_deploy_key_routes() {
    let http = Fake {
        body: r#"{"id":"k1","token":"stair-deploy.web.secret"}"#.into(),
        ..server(&[201])
    };
    let (code, http, out, err) = stair(&["deploy-key", "create", "web", "--org", "acme"], http);
    assert_eq!(code, 0);
    assert_eq!(out, "stair-deploy.web.secret\n");
    assert!(err.contains("30 seconds"), "{err}");
    {
        let seen = http.seen.borrow();
        assert_eq!(seen[0].method, Method::POST);
        assert_eq!(seen[0].url.path(), "/v1/orgs/acme/deploy-keys");
        assert_eq!(seen[0].body.as_deref(), Some(r#"{"name":"web"}"#));
    }

    let (code, http, _, _) = stair(&["deploy-key", "list", "--org", "acme"], server(&[200]));
    assert_eq!(code, 0);
    {
        let seen = http.seen.borrow();
        assert_eq!(seen[0].method, Method::GET);
        assert_eq!(seen[0].url.path(), "/v1/orgs/acme/deploy-keys");
    }

    let (code, http, _, _) = stair(
        &["deploy-key", "revoke", "k1", "--org", "acme", "--yes"],
        server(&[204]),
    );
    assert_eq!(code, 0);
    let seen = http.seen.borrow();
    assert_eq!(seen[0].method, Method::DELETE);
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/deploy-keys/k1");
}

/// V16: an unknown `deploy-key` verb or a missing argument is a usage error and sends nothing.
#[test]
fn deploy_key_bad_words_are_usage_errors() {
    let cases: [&[&str]; 5] = [
        &["deploy-key", "rotate", "web", "--org", "acme"],
        &["deploy-key", "create", "--org", "acme"],
        &["deploy-key", "revoke", "--org", "acme"],
        &["deploy-key", "create", "web", "--role", "admin"],
        &["deploy-key"],
    ];
    for args in cases {
        let (code, http, out, _) = stair(args, server(&[]));
        assert_eq!(code, 2, "{args:?}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
        assert!(out.is_empty(), "{args:?}");
    }
}

/// The mint reply's `next` step reaches stderr; stdout stays the token alone.
#[test]
fn token_mint_prints_the_servers_next_step_on_stderr() {
    let http = Fake {
        body: r#"{"id":"t1","token":"stair-svc.secret","next":"grant service:etl"}"#.into(),
        ..server(&[201])
    };
    let args = [
        "token", "create", "etl", "--role", "reader", "--org", "acme",
    ];
    let (code, _, out, err) = stair(&args, http);
    assert_eq!((code, out.as_str()), (0, "stair-svc.secret\n"));
    assert!(err.contains("next: grant service:etl"), "{err}");
}

#[test]
fn token_list_and_revoke_send_the_org_or_global_route() {
    let cases: [(&[&str], Method, &str); 4] = [
        (
            &["token", "list", "--org", "acme"],
            Method::GET,
            "/v1/orgs/acme/service-tokens",
        ),
        (
            &["token", "revoke", "t1", "--org", "acme", "--yes"],
            Method::DELETE,
            "/v1/orgs/acme/service-tokens/t1",
        ),
        (
            &["token", "list", "--global"],
            Method::GET,
            "/v1/service-tokens",
        ),
        (
            &["token", "revoke", "t1", "--global", "--yes"],
            Method::DELETE,
            "/v1/service-tokens/t1",
        ),
    ];
    for (args, method, path) in cases {
        let (code, http, _, err) = stair(args, server(&[200]));
        assert_eq!(code, 0, "{args:?} {err}");
        let seen = http.seen.borrow();
        assert_eq!(seen[0].method, method, "{args:?}");
        assert_eq!(seen[0].url.path(), path, "{args:?}");
    }
}

#[test]
fn access_names_a_bad_role_or_right_and_sends_nothing() {
    let cases: [(&[&str], &str); 3] = [
        (
            &["access", "table", "set", "t", "user:a", "select"],
            "right must be one of reader, writer; got `select`",
        ),
        (
            &["access", "member", "set", "service:a", "reader"],
            "role must be one of admin, member; got `reader`",
        ),
        (
            &["access", "org", "set", "user:a", "owner"],
            "right must be one of reader, writer, creator; got `owner`",
        ),
    ];
    for (args, message) in cases {
        let (code, http, _, err) = stair(args, server(&[]));
        assert_eq!(code, 2, "{args:?}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
        assert!(err.contains(message), "{err}");
    }
}

#[test]
fn p1310_token_mint_with_read_grants_each_table_after_printing_the_secret() {
    let http = Fake {
        bodies: RefCell::new(
            [r#"{"token":"stair-svc.secret","next":"grant service:bot"}"#.to_owned()].into(),
        ),
        ..server(&[201, 204, 404])
    };
    let args = [
        "token", "create", "bot", "--role", "reader", "--read", "orders", "--read", "items",
        "--org", "acme",
    ];
    let (code, http, out, err) = stair(&args, http);
    assert_eq!(code, 1);
    assert_eq!(out, "stair-svc.secret\n");
    assert!(err.contains("30 seconds"), "{err}");
    assert!(!err.contains("stair-svc.secret"), "{err}");
    assert!(
        err.contains("stair access table set items service:bot reader"),
        "{err}"
    );
    let seen = http.seen.borrow();
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].url.path(), "/v1/orgs/acme/service-tokens");
    assert_eq!(
        seen[0].body.as_deref(),
        Some(r#"{"name":"bot","role":"reader"}"#)
    );
    assert_eq!(
        seen[1].url.path(),
        "/v1/orgs/acme/access/tables/orders/service:bot"
    );
    assert_eq!(seen[1].body.as_deref(), Some(r#"{"right":"reader"}"#));
}

#[test]
fn tables_lists_the_readable_tables_when_the_state_route_is_refused() {
    let page = r#"[{"name":"orders","kind":"operational","warnings":[]}]"#;
    let http = Fake {
        bodies: RefCell::new(["{}", page, "[]"].map(str::to_owned).into()),
        ..server(&[401, 200, 200])
    };
    let (code, http, out, err) = stair(&["tables", "--org", "acme"], http);
    assert_eq!(code, 0, "{err}");
    assert!(
        out.contains("orders") && out.contains("operational"),
        "{out}"
    );
    let seen = http.seen.borrow();
    assert_eq!(seen[1].url.path(), "/v1/orgs/acme/tables");
    assert_eq!(seen[2].url.query(), Some("offset=1"));
}

#[test]
fn help_after_any_verb_sends_nothing() {
    for args in [
        &["project", "use", "--help"][..],
        &["token", "create", "-h"][..],
        &["config", "apply", "--yes", "--help"][..],
    ] {
        let (code, http, out, _) = stair(args, server(&[]));
        assert_eq!(code, 0, "{args:?}");
        assert!(out.contains("stair "), "{args:?}");
        assert!(http.seen.borrow().is_empty());
    }
}

#[test]
fn use_never_takes_a_flag_or_list_as_an_org() {
    let words = |list: &[&str]| list.iter().map(|w| (*w).to_owned()).collect::<Vec<_>>();
    assert_eq!(stair_cli::use_target(&words(&[])), Ok(None));
    assert_eq!(stair_cli::use_target(&words(&["acme"])), Ok(Some("acme")));
    let bad: [&[&str]; 4] = [&["--org"], &["-x"], &["list"], &["set", "acme"]];
    for list in bad {
        assert!(stair_cli::use_target(&words(list)).is_err(), "{list:?}");
    }
}

/// V29: `create` sends only the keys its flags give, prints the token alone on stdout, and the id
/// and expiry on stderr, with no note to wait.
#[test]
fn access_token_create_prints_the_token_alone() {
    let issued = r#"{"id":"t1","token":"stair-access.t1.ab","name":"agent","project":null,
        "created_at":"2026-12-22T00:00:00Z","expires_at":"2026-12-29T00:00:00Z"}"#;
    let cases: [(&[&str], &str); 3] = [
        (&["agent"], r#"{"name":"agent"}"#),
        (
            &["agent", "--project", "shop", "--expires", "30"],
            r#"{"name":"agent","project":"shop","expires_in_days":30}"#,
        ),
        (
            &["agent", "--expires", "90", "--project", "shop"],
            r#"{"name":"agent","expires_in_days":90,"project":"shop"}"#,
        ),
    ];
    for (words, body) in cases {
        let args: Vec<&str> = ["access-token", "create"]
            .into_iter()
            .chain(words.iter().copied())
            .collect();
        // `--project` is looked up first, so a name works.
        let listed = r#"{"orgs":[{"org_id":"shop","name":"The Shop"}]}"#;
        let named = args.contains(&"--project");
        let http = Fake {
            body: issued.into(),
            bodies: RefCell::new(named.then(|| listed.to_owned()).into_iter().collect()),
            ..server(if named { &[200, 201] } else { &[201] })
        };
        let (code, http, out, err) = stair(&args, http);
        assert_eq!(code, 0, "{args:?} {err}");
        assert_eq!(out, "stair-access.t1.ab\n");
        assert_eq!(err, "id: t1\nexpires: 2026-12-29T00:00:00Z\n");
        let seen = http.seen.borrow();
        assert_eq!(seen.len(), if named { 2 } else { 1 });
        let seen = &seen[seen.len() - 1..];
        assert_eq!(seen[0].method, Method::POST);
        assert_eq!(seen[0].url.as_str(), "http://host:8080/v1/access-tokens");
        assert_eq!(seen[0].body.as_deref(), Some(body));
    }
}

/// V29: `list` prints the reply body, `revoke` prints `ok`, and `--person` is percent-encoded.
#[test]
fn access_token_list_and_revoke_send_the_token_routes() {
    let cases: [(&[&str], u16, Method, &str, &str); 4] = [
        (&["list"], 200, Method::GET, "/v1/access-tokens", "{}\n"),
        (
            &["list", "--person", "u_1"],
            200,
            Method::GET,
            "/v1/access-tokens?person=u_1",
            "{}\n",
        ),
        (
            &["list", "--person", "a&person=b"],
            200,
            Method::GET,
            "/v1/access-tokens?person=a%26person%3Db",
            "{}\n",
        ),
        (
            &["revoke", "t1", "--yes"],
            204,
            Method::DELETE,
            "/v1/access-tokens/t1",
            "ok\n",
        ),
    ];
    for (words, status, method, target, printed) in cases {
        let args: Vec<&str> = ["access-token"]
            .into_iter()
            .chain(words.iter().copied())
            .collect();
        let (code, http, out, err) = stair(&args, server(&[status]));
        assert_eq!(code, 0, "{args:?} {err}");
        assert_eq!(out, printed, "{args:?}");
        let seen = http.seen.borrow();
        assert_eq!(seen.len(), 1, "{args:?}");
        assert_eq!(seen[0].method, method, "{args:?}");
        assert_eq!(
            seen[0].url.as_str().strip_prefix("http://host:8080"),
            Some(target)
        );
        assert_eq!(seen[0].body, None, "{args:?}");
    }
}

#[test]
fn access_token_refusal_prints_nothing_on_stdout() {
    let http = Fake {
        body: r#"{"code":"token_limit","message":"Too many tokens."}"#.into(),
        ..server(&[409])
    };
    let (code, _, out, err) = stair(&["access-token", "create", "agent"], http);
    assert_eq!((code, out.as_str()), (1, ""));
    assert!(err.contains("token_limit"), "{err}");
}

#[test]
fn access_token_bad_words_send_nothing() {
    let cases: [&[&str]; 13] = [
        &["access-token"],
        &["access-token", "rotate", "t1"],
        &["access-token", "create"],
        &["access-token", "create", "--project", "shop"],
        &["access-token", "create", "a", "--project"],
        &["access-token", "create", "a", "--project", "--expires"],
        &["access-token", "create", "a", "--expires", "soon"],
        &["access-token", "create", "a", "--expires", "-1"],
        &[
            "access-token",
            "create",
            "a",
            "--expires",
            "1",
            "--expires",
            "2",
        ],
        &["access-token", "create", "a", "--org", "acme"],
        &["access-token", "list", "--person"],
        &["access-token", "revoke"],
        &["access-token", "revoke", "--person"],
    ];
    for args in cases {
        let (code, http, out, _) = stair(args, server(&[]));
        assert_eq!(code, 2, "{args:?}");
        assert!(http.seen.borrow().is_empty(), "{args:?}");
        assert!(out.is_empty(), "{args:?}");
    }
}

#[test]
fn access_token_usage_and_help_name_the_verbs() {
    let (_, _, text, _) = stair(&["help", "access-token"], server(&[]));
    for word in ["access-token create", "--expires", "--person"] {
        assert!(text.contains(word), "{word} missing from {text}");
    }
}

#[test]
fn project_list_names_unavailable_projects_on_stderr_only() {
    let reply = r#"{"orgs":[{"org_id":"shop","name":"Shop"}],"unavailable":["lab"]}"#;
    let fake = || Fake {
        body: reply.into(),
        ..server(&[200])
    };
    let bearer = "stair-access.t1.ab";

    let (code, _, out, err) = stair_with(bearer, &["project", "list"], fake());
    assert_eq!(code, 0, "{err}");
    assert!(out.contains("Shop") && !out.contains("lab"), "{out}");
    assert_eq!(err, "note: unavailable right now, so not listed: lab\n");

    let (code, _, out, err) = stair_with(bearer, &["project", "ls", "--json"], fake());
    assert_eq!((code, err.as_str()), (0, ""));
    let body: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(body["projects"][0]["id"], "shop");
    assert_eq!(body["unavailable"][0], "lab");
}

/// V30 (PD9): only an access token asks for the caller's own projects.
#[test]
fn project_list_asks_for_created_projects_only_with_an_access_token() {
    let reply = r#"{"orgs":[{"org_id":"shop","name":"Shop"}]}"#;
    let cases = [
        ("stair-access.t1.ab", Some("creator=me")),
        ("stair-svc.t1.ab", None),
    ];
    for (bearer, query) in cases {
        let http = Fake {
            body: reply.into(),
            ..server(&[200])
        };
        let (code, http, _, err) = stair_with(bearer, &["project", "list"], http);
        assert_eq!(code, 0, "{bearer} {err}");
        let seen = http.seen.borrow();
        assert_eq!(seen.len(), 1);
        assert_eq!(seen[0].url.path(), "/v1/orgs");
        assert_eq!(seen[0].url.query(), query, "{bearer}");
    }
}
