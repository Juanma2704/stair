// SPDX-License-Identifier: Apache-2.0
//! `stair`: env and arguments in, one HTTP request out. No runtime. Only a deploy is sent again.

use std::io;
use std::process::exit;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use std::io::IsTerminal;

use stair_cli::device::Issuer;
use stair_cli::login::{Person, SignIn};
use stair_cli::profile;
use stair_cli::project::Project;
use stair_cli::{
    Console, Env, Http, HttpReply, HttpRequest, Method, Precondition, Reauth, added_env, exec,
    find_sdk, folder, is_app, old_plan, repl, run, served_org, wants_session,
};
use stair_org::deploy_wait;
use uuid::Uuid;

const APPLY_TIMEOUT_SECS: &str = "STAIR_APPLY_TIMEOUT_SECS";
const DEFAULT_APPLY_TIMEOUT_SECS: u64 = 60;
const MAX_APPLY_TIMEOUT_SECS: u64 = 3600;
/// Added to the server's deadline, so the server answers first.
const WAIT_MARGIN: Duration = Duration::from_secs(30);

/// How long to wait for a reply: how long the server waits for a deploy, from its deadline (set
/// the same in both environments), plus a margin. The deadline is a positive whole number of
/// seconds, at most an hour.
fn reply_wait(raw: Option<&str>) -> Result<Duration, String> {
    let secs = match raw {
        None => DEFAULT_APPLY_TIMEOUT_SECS,
        Some(raw) => raw
            .parse()
            .map_err(|_| format!("{APPLY_TIMEOUT_SECS} is not a whole number of seconds"))?,
    };
    if !(1..=MAX_APPLY_TIMEOUT_SECS).contains(&secs) {
        return Err(format!(
            "{APPLY_TIMEOUT_SECS} must be from 1 to {MAX_APPLY_TIMEOUT_SECS} seconds"
        ));
    }
    Ok(deploy_wait(Duration::from_secs(secs)) + WAIT_MARGIN)
}

/// The pause between two sends of one deploy.
const RESEND_PAUSE: Duration = Duration::from_secs(1);

/// TCP keepalives notice a server that died without closing in about 10 s.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(5);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(1);
const KEEPALIVE_RETRIES: u32 = 5;

/// How often a request that has not been answered reports on stderr.
const PROGRESS_EVERY: Duration = Duration::from_secs(30);

/// Runs `work`; while it runs, calls `tick` with the time elapsed every `every`. `tick` writes to
/// stderr, so stdout stays the final answer only.
fn with_progress<T>(
    every: Duration,
    tick: impl Fn(Duration) + Sync,
    work: impl FnOnce() -> T,
) -> T {
    let (done, finished) = mpsc::channel::<()>();
    let tick = &tick;
    thread::scope(|scope| {
        scope.spawn(move || {
            let started = Instant::now();
            while let Err(RecvTimeoutError::Timeout) = finished.recv_timeout(every) {
                tick(started.elapsed());
            }
        });
        let result = work();
        drop(done);
        result
    })
}

/// The message for a failed request or body read. The timeout covers both.
fn request_failure(error: reqwest::Error) -> String {
    if error.is_timeout() {
        return format!(
            "no reply in time. The apply may still be running. Run the same command again; it resumes. {APPLY_TIMEOUT_SECS} must match the server's."
        );
    }
    error.to_string()
}

struct Blocking {
    client: reqwest::blocking::Client,
    reply_wait: Duration,
    /// The `Idempotency-Key` of this command's deploy: one command deploys at most once.
    deploy_id: Uuid,
}

impl Blocking {
    fn new(reply_wait: Duration) -> reqwest::Result<Self> {
        let client = reqwest::blocking::Client::builder()
            .timeout(reply_wait)
            .tcp_keepalive(KEEPALIVE_IDLE)
            .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
            .tcp_keepalive_retries(KEEPALIVE_RETRIES)
            .build()?;
        Ok(Self {
            client,
            reply_wait,
            deploy_id: Uuid::new_v4(),
        })
    }

    /// One send and its whole reply, both within `timeout`.
    fn exchange(
        &self,
        r: &HttpRequest,
        deploy_id: Option<Uuid>,
        timeout: Duration,
    ) -> reqwest::Result<HttpReply> {
        let mut request = self
            .client
            .request(r.method.clone(), r.url.clone())
            .timeout(timeout)
            .bearer_auth(&r.bearer);
        if !r.by.is_empty() {
            request = request.header("Stair-By", &r.by);
        }
        request = match &r.precondition {
            Some(Precondition::IfMatch(revision)) => {
                request.header("If-Match", format!("\"{revision}\""))
            }
            Some(Precondition::IfNoneMatch) => request.header("If-None-Match", "*"),
            None => request,
        };
        if let Some(id) = deploy_id {
            request = request.header("Idempotency-Key", id.to_string());
        }
        if let Some(body) = &r.body {
            request = request
                .header("Content-Type", "application/json")
                .body(body.clone());
        }
        let response = request.send()?;
        let status = response.status().as_u16();
        let etag = response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = response.text()?;
        Ok(HttpReply { status, etag, body })
    }
}

/// A 502, 503 or 504 that stair did not write: a proxy answered for a server it could not
/// reach, so nothing is known about the request.
fn is_gateway_failure(reply: &HttpReply) -> bool {
    matches!(reply.status, 502..=504)
        && !serde_json::from_str::<serde_json::Value>(&reply.body)
            .is_ok_and(|body| body["code"].is_string() && body["message"].is_string())
}

impl Http for Blocking {
    /// A deploy goes out again, with the same id, until it is answered or `reply_wait` ends.
    /// Every other request goes out once.
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        let waiting = format!("{} {}", r.method, r.url.path());
        // The one conditional PUT is `apply`, which is a deploy.
        let deploy_id =
            (r.method == Method::PUT && r.precondition.is_some()).then_some(self.deploy_id);
        let tick = |elapsed: Duration| {
            eprintln!("waiting on {waiting}... {}s elapsed", elapsed.as_secs());
        };
        with_progress(PROGRESS_EVERY, tick, || {
            let give_up = Instant::now() + self.reply_wait;
            loop {
                let remaining = give_up.saturating_duration_since(Instant::now());
                let reply = self.exchange(&r, deploy_id, remaining);
                let unanswered = reply.as_ref().map_or(true, is_gateway_failure);
                if deploy_id.is_none() || !unanswered || Instant::now() + RESEND_PAUSE >= give_up {
                    return reply.map_err(request_failure);
                }
                thread::sleep(RESEND_PAUSE);
            }
        })
    }
}

impl Issuer for Blocking {
    fn post_form(&self, url: &str, form: &[(&str, &str)]) -> Result<(u16, String), String> {
        let response = self
            .client
            .post(url)
            .form(form)
            .send()
            .map_err(|error| error.without_url().to_string())?;
        let status = response.status().as_u16();
        let body = response.text().map_err(|error| error.to_string())?;
        Ok((status, body))
    }
}

/// Asks on the terminal. Without a terminal there is nobody to ask: `None`.
struct Terminal {
    /// The project of the saved sign-in, for its name.
    saved: Option<Project>,
}

impl Console for Terminal {
    fn interactive(&self) -> bool {
        io::stdin().is_terminal()
    }

    fn select(
        &self,
        prompt: &str,
        items: &[(String, String)],
        initial: Option<usize>,
    ) -> Option<usize> {
        Person::select(self, prompt, items, initial)
    }

    fn project_name(&self, id: &str) -> Option<String> {
        let saved = self.saved.as_ref().filter(|project| project.id == id)?;
        saved.name.clone()
    }

    fn stdout_is_terminal(&self) -> bool {
        io::stdout().is_terminal()
    }

    fn confirm(&self, question: &str) -> Option<bool> {
        let stdin = io::stdin();
        if !stdin.is_terminal() {
            return None;
        }
        eprint!("{question} [y/N] ");
        io::Write::flush(&mut io::stderr()).ok();
        let mut answer = String::new();
        stdin.read_line(&mut answer).ok()?;
        Some(matches!(answer.trim(), "y" | "Y" | "yes"))
    }
}

const DEFAULT_PROFILE: &str = "default";

fn real_env(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

/// Reports a failure that happens before a command runs, and exits.
fn fail(json: bool, code: i32, message: &str) -> ! {
    if json {
        let kind = if code == 2 { "usage" } else { "refused" };
        eprintln!(
            "{}",
            serde_json::json!({ "error": { "code": kind, "message": message } })
        );
    } else {
        eprintln!("{message}");
    }
    exit(code);
}

/// Runs an app command in the project's SDK (P19.8 D2). It returns only when the arguments name
/// no app command. Nothing of the saved sign-in is read except for D3's commands.
fn app_command(args: &[String], dir: &std::path::Path) {
    let mut words = args.get(1..).unwrap_or_default().to_vec();
    // `--profile` is this binary's flag: taken out where it picks the sign-in, or leads.
    let leads = words.first().is_some_and(|word| word == "--profile");
    let mut without = words.clone();
    let profile = take_profile(&mut without);
    if leads || wants_session(&without) {
        words = without;
    }
    if !is_app(&words) || stair_cli::help_answer(args, false).is_some() {
        return;
    }
    let report = |failure: stair_cli::Failure| -> ! {
        eprintln!("{failure}");
        exit(failure.exit_code());
    };
    if let Some(message) = old_plan(&words, dir) {
        fail(false, 2, message);
    }
    let from = folder(&words).map_or_else(|| dir.to_owned(), |folder| dir.join(folder));
    let launcher = std::env::var_os("STAIR_SDK_DIR").map(std::path::PathBuf::from);
    let sdk = find_sdk(&from, launcher.as_deref()).unwrap_or_else(|failure| report(failure));
    let add = if wants_session(&words) {
        session(profile.or_else(|| real_env("STAIR_PROFILE")))
            .map(|session| added_env(&words, &|key| real_env(key).is_some(), &session))
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    report(exec(&sdk, &words, &add));
}

/// The signed-in person for `deploy --as-admin` (D3). A saved token goes only to the server it
/// was saved for. `None` without a sign-in or a URL.
fn session(profile_name: Option<String>) -> Option<Env> {
    let saved = profile::load(&config_dir(), profile_name.as_deref())
        .unwrap_or_else(|reason| fail(false, 1, &reason));
    let saved_url = saved.as_ref().map(|(_, p)| p.url.clone());
    let url = real_env("STAIR_URL").or_else(|| saved_url.clone())?;
    let source = profile::source(
        &real_env,
        saved.as_ref().map(|(n, p)| (n.as_str(), p)),
        &config_dir(),
    );
    let from_env = real_env("STAIR_TOKEN").is_some_and(|token| !token.is_empty())
        || real_env("STAIR_TOKEN_COMMAND").is_some_and(|command| !command.is_empty());
    let same_server =
        saved_url.is_some_and(|saved| saved.trim_end_matches('/') == url.trim_end_matches('/'));
    let token = if real_env("STAIR_ADMIN_TOKEN").is_some() || !(from_env || same_server) {
        None
    } else {
        let wait = Duration::from_secs(DEFAULT_APPLY_TIMEOUT_SECS);
        let issuer = Blocking::new(wait)
            .unwrap_or_else(|error| fail(false, 1, &format!("http client: {error}")));
        source
            .token(&issuer)
            .unwrap_or_else(|reason| fail(false, 1, &reason))
    };
    Some(Env {
        url,
        token: token.unwrap_or_default(),
        by: String::new(),
    })
}

/// Removes `--profile <name>` from the arguments and returns the name.
fn take_profile(args: &mut Vec<String>) -> Option<String> {
    let at = args.iter().position(|arg| arg == "--profile")?;
    let name = args.get(at + 1).cloned();
    args.drain(at..(at + 2).min(args.len()));
    name
}

fn flag(args: &[String], name: &str) -> Option<String> {
    let at = args.iter().position(|arg| arg == name)?;
    args.get(at + 1).cloned()
}

fn config_dir() -> std::path::PathBuf {
    profile::config_dir(&real_env).unwrap_or_else(|| std::path::PathBuf::from(".stair-config"))
}

impl Person for Terminal {
    fn interactive(&self) -> bool {
        io::stdin().is_terminal()
    }

    fn ask(&self, prompt: &str) -> String {
        eprint!("{prompt}");
        io::Write::flush(&mut io::stderr()).ok();
        let mut line = String::new();
        io::stdin().read_line(&mut line).ok();
        line.trim().to_owned()
    }

    fn ask_secret(&self, prompt: &str) -> String {
        rpassword::prompt_password(prompt).unwrap_or_default()
    }

    fn select(
        &self,
        prompt: &str,
        items: &[(String, String)],
        initial: Option<usize>,
    ) -> Option<usize> {
        let mut select = cliclack::select(prompt);
        for (index, (label, hint)) in items.iter().enumerate() {
            select = select.item(index, label, hint);
        }
        if let Some(index) = initial {
            select = select.initial_value(index);
        }
        select.interact().ok()
    }

    fn say(&self, line: &str) {
        eprintln!("{line}");
    }

    fn print(&self, line: &str) {
        println!("{line}");
    }

    /// Best effort: the URL is also printed, so a missing opener is not an error.
    fn open_browser(&self, url: &str) {
        let opener = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        let _ = std::process::Command::new(opener)
            .arg(url)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    }
}

fn main() {
    let mut args: Vec<String> = std::env::args().collect();
    let dir = match std::env::current_dir() {
        Ok(dir) => dir,
        Err(error) => {
            eprintln!("working directory: {error}");
            exit(2);
        }
    };
    // Before anything this binary reads or checks, so `deploy --cmd` behaves as in the SDK.
    app_command(&args, &dir);
    let json = args.iter().any(|arg| arg == "--json");
    let wait = reply_wait(real_env(APPLY_TIMEOUT_SECS).as_deref())
        .unwrap_or_else(|reason| fail(json, 2, &reason));
    let http = match Blocking::new(wait) {
        Ok(http) => http,
        Err(error) => fail(json, 1, &format!("http client: {error}")),
    };
    let chosen = take_profile(&mut args).or_else(|| real_env("STAIR_PROFILE"));
    // Before any verb: `login --help` and `project use --help` neither prompt nor write.
    let mut words = args.clone();
    let as_json = stair_cli::take_json(&mut words);
    if let Some(text) = stair_cli::help_answer(&words, as_json) {
        print!("{text}");
        exit(0);
    }
    let verb = words.get(1).map(String::as_str);
    let config = config_dir();
    let sign_in = SignIn {
        env: &real_env,
        config_dir: &config,
        folder: &dir,
        http: &http,
        issuer: &http,
        person: &Terminal { saved: None },
        json: as_json,
    };
    if verb == Some("login") {
        let name = chosen.as_deref().unwrap_or(DEFAULT_PROFILE);
        exit(sign_in.login(&words[2..], name));
    }
    if verb == Some("logout") {
        let saved = profile::load(&config_dir(), chosen.as_deref())
            .ok()
            .flatten()
            .map(|(name, _)| name);
        let name = words.get(2).cloned().or(saved);
        let removed = name.as_deref().map(|n| profile::remove(&config_dir(), n));
        match (name, removed) {
            (Some(name), Some(Ok(true))) if as_json => {
                println!("{}", serde_json::json!({ "logged_out": name }));
            }
            (Some(name), Some(Ok(true))) => println!("✓ logged out of '{name}'"),
            _ => fail(as_json, 1, "no such profile"),
        }
        exit(0);
    }
    let saved = profile::load(&config_dir(), chosen.as_deref())
        .unwrap_or_else(|reason| fail(as_json, 1, &reason));
    if verb == Some("project") && words.get(2).is_some_and(|word| word == "use") {
        exit(sign_in.use_project(&words[3..], saved));
    }
    let file_org = std::fs::read_to_string(dir.join(".stair").join("org"))
        .ok()
        .map(|text| text.trim().to_owned())
        .filter(|org| !org.is_empty());
    let default_org = file_org.or_else(|| {
        let (_, login) = saved.as_ref()?;
        Some(login.project.as_ref()?.id.clone())
    });
    let source = profile::source(
        &real_env,
        saved.as_ref().map(|(n, p)| (n.as_str(), p)),
        &config_dir(),
    );
    let issuer = &http;
    let http = Reauth {
        inner: &http,
        source: &source,
        issuer,
    };
    let layered = |key: &str| {
        if key == "STAIR_TOKEN" {
            return source
                .token(issuer)
                .unwrap_or_else(|reason| fail(as_json, 1, &reason));
        }
        real_env(key).or_else(|| match (key, &saved) {
            ("STAIR_URL", Some((_, p))) => Some(p.url.clone()),
            ("STAIR_ORG", _) => default_org.clone(),
            _ => None,
        })
    };
    let terminal = Terminal {
        saved: saved.as_ref().and_then(|(_, p)| p.project.clone()),
    };
    if verb == Some("sql") {
        if as_json {
            fail(true, 2, "sql is a shell: use `stair query --json`");
        }
        let missing = |what: &str| -> ! { fail(false, 2, &format!("{what}: run `stair login`")) };
        let (Some(url), Some(token)) = (layered("STAIR_URL"), layered("STAIR_TOKEN")) else {
            missing("not logged in")
        };
        let env = Env {
            url,
            token,
            by: "stair-cli".into(),
        };
        let mut words = words.clone();
        let named = stair_cli::take_project(&mut words, &layered, &http)
            .unwrap_or_else(|f| fail(false, 1, &f.to_string()));
        let org = named
            .map(|project| project.id)
            .or_else(|| flag(&words, "--org"))
            .or_else(|| layered("STAIR_PROJECT"))
            .or_else(|| layered("STAIR_ORG"))
            .or_else(|| served_org(&layered, &http));
        let Some(org) = org else {
            missing("no project (use --project or `stair login`)")
        };
        let name = saved.as_ref().map_or("env", |(name, _)| name.as_str());
        let history = profile::config_dir(&real_env).map(|dir| dir.join("history"));
        exit(repl::run(&env, &http, &org, name, history));
    }
    let code = run(
        &args,
        &layered,
        &dir,
        // Not locked: the progress tick writes to stderr from another thread while `run` runs.
        &mut io::stdout(),
        &mut io::stderr(),
        &http,
        &terminal,
    );
    exit(code);
}

#[cfg(test)]
mod tests {
    use super::*;
    use stair_cli::{Method, Url};

    #[test]
    fn p1311_reply_wait_is_the_deploy_wait_plus_30_seconds() {
        let secs = Duration::from_secs;
        assert_eq!(reply_wait(None).unwrap(), secs(210));
        assert_eq!(reply_wait(Some("120")).unwrap(), secs(330));
        assert_eq!(reply_wait(Some("3600")).unwrap(), secs(7290));
        for bad in ["0", "abc", "3601", "-1", ""] {
            let error = reply_wait(Some(bad)).unwrap_err();
            assert!(error.contains(APPLY_TIMEOUT_SECS), "{bad}");
        }
    }

    #[test]
    fn a_slow_request_reports_elapsed_time_and_a_fast_one_does_not() {
        let ticks = std::sync::Mutex::new(Vec::new());
        let tick = |elapsed: Duration| ticks.lock().unwrap().push(elapsed);

        let slow = with_progress(Duration::from_millis(20), tick, || {
            thread::sleep(Duration::from_millis(100));
            7
        });
        assert_eq!(slow, 7);
        assert!(!ticks.lock().unwrap().is_empty());

        ticks.lock().unwrap().clear();
        with_progress(Duration::from_secs(60), tick, || ());
        assert!(ticks.lock().unwrap().is_empty());
    }

    #[test]
    fn an_expired_timeout_says_to_run_the_same_command_again() {
        // Accepts the connection and never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let error = Blocking::new(Duration::from_millis(200))
            .unwrap()
            .send(HttpRequest {
                method: Method::GET,
                url: Url::parse(&url).unwrap(),
                bearer: String::new(),
                by: String::new(),
                precondition: None,
                body: None,
            })
            .err()
            .expect("the stub never answers");
        assert!(error.contains("may still be running"), "{error}");
        assert!(error.contains("same command again"), "{error}");
        assert!(error.contains(APPLY_TIMEOUT_SECS), "{error}");
    }

    #[test]
    fn a_body_that_never_ends_gets_the_same_timeout_message() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            assert!(socket.read(&mut [0; 4096]).unwrap() > 0);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 100\r\n\r\nshort")
                .unwrap();
            thread::sleep(Duration::from_secs(2));
        });
        let error = Blocking::new(Duration::from_millis(300))
            .unwrap()
            .send(HttpRequest {
                method: Method::GET,
                url: Url::parse(&url).unwrap(),
                bearer: String::new(),
                by: String::new(),
                precondition: None,
                body: None,
            })
            .err()
            .expect("the body never completes");
        assert!(error.contains("same command again"), "{error}");
    }

    /// Reads one request, head and body, and returns it in lower case.
    fn read_request(socket: &mut std::net::TcpStream) -> String {
        use std::io::Read;
        let mut bytes = Vec::new();
        let mut chunk = [0; 4096];
        loop {
            let read = socket.read(&mut chunk).unwrap();
            assert!(read > 0, "the request ended early");
            bytes.extend_from_slice(&chunk[..read]);
            let text = String::from_utf8_lossy(&bytes).to_lowercase();
            let Some((head, body)) = text.split_once("\r\n\r\n") else {
                continue;
            };
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |length| length.parse().unwrap());
            if body.len() >= length {
                return text;
            }
        }
    }

    /// A server that answers one connection with each of `replies`, in order; `None` closes
    /// it without a reply. Returns its URL and the requests it got.
    fn scripted(replies: Vec<Option<(u16, &'static str)>>) -> (Url, mpsc::Receiver<String>) {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/v1/orgs/acme/config",
            listener.local_addr().unwrap()
        );
        let (seen, requests) = mpsc::channel();
        thread::spawn(move || {
            for reply in replies {
                let (mut socket, _) = listener.accept().unwrap();
                seen.send(read_request(&mut socket)).unwrap();
                if let Some((status, body)) = reply {
                    let length = body.len();
                    write!(
                        socket,
                        "HTTP/1.1 {status} x\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n{body}"
                    )
                    .unwrap();
                }
            }
        });
        (Url::parse(&url).unwrap(), requests)
    }

    fn apply_request(url: Url) -> HttpRequest {
        HttpRequest {
            method: Method::PUT,
            url,
            bearer: String::new(),
            by: "tester".to_owned(),
            precondition: Some(Precondition::IfNoneMatch),
            body: Some("{}".to_owned()),
        }
    }

    fn key_of(request: &str) -> Option<&str> {
        request
            .lines()
            .find_map(|line| line.strip_prefix("idempotency-key: "))
    }

    #[test]
    fn p1311_a_cut_deploy_is_sent_again_with_one_key() {
        let (url, requests) = scripted(vec![
            None,
            Some((502, "bad gateway")),
            Some((503, r#"{"message":"no upstream"}"#)),
            Some((504, "")),
            Some((200, "done")),
        ]);
        let http = Blocking::new(Duration::from_secs(30)).unwrap();

        let reply = http.send(apply_request(url)).unwrap();

        assert_eq!((reply.status, reply.body.as_str()), (200, "done"));
        let requests: Vec<String> = requests.iter().collect();
        assert_eq!(requests.len(), 5);
        let key = key_of(&requests[0]).expect("a deploy carries a key");
        assert!(Uuid::parse_str(key).is_ok(), "{key}");
        for request in &requests {
            assert_eq!(key_of(request), Some(key));
            assert!(request.contains("if-none-match: *"), "{request}");
        }
    }

    #[test]
    fn p1311_radians_own_failure_is_the_answer() {
        let body = r#"{"code":"unavailable","message":"m"}"#;
        let (url, requests) = scripted(vec![Some((503, body))]);
        let http = Blocking::new(Duration::from_secs(30)).unwrap();

        let reply = http.send(apply_request(url)).unwrap();

        assert_eq!((reply.status, reply.body.as_str()), (503, body));
        assert_eq!(requests.iter().count(), 1);
    }

    #[test]
    fn p1311_any_other_change_is_sent_once_and_has_no_key() {
        for reply in [None, Some((502, "bad gateway"))] {
            let (url, requests) = scripted(vec![reply]);
            let http = Blocking::new(Duration::from_secs(30)).unwrap();
            let purge = HttpRequest {
                method: Method::POST,
                precondition: None,
                ..apply_request(url)
            };

            let answer = http.send(purge);

            assert_eq!(answer.ok().map(|reply| reply.status), reply.map(|r| r.0));
            let requests: Vec<String> = requests.iter().collect();
            assert_eq!(requests.len(), 1);
            assert_eq!(key_of(&requests[0]), None);
        }
    }

    #[test]
    fn p1311_a_deploy_stops_being_sent_at_the_reply_wait() {
        let (url, requests) = scripted(vec![Some((502, "bad gateway")); 2]);
        // Room for the first send and one more after the pause.
        let http = Blocking::new(Duration::from_millis(1500)).unwrap();

        let reply = http.send(apply_request(url)).unwrap();

        assert_eq!(reply.status, 502);
        assert_eq!(requests.iter().count(), 2);
    }
}
