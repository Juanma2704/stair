// SPDX-License-Identifier: Apache-2.0
//! `stair`: an org's config as a working file, edited offline and applied over the Table
//! API's org routes (P12.34). Exit codes: 0 success, 1 the server, a plan or a person refused,
//! 2 usage or env error.

mod app;
mod args;
mod command;
mod db;
pub mod device;
mod edit;
mod r#gen;
pub mod login;
pub mod profile;
pub mod project;
mod query;
mod render;
pub mod repl;
mod runs;
mod sources;
mod stored;
mod work;

use std::cell::OnceCell;
use std::io::Write;
use std::path::Path;

use args::{Command, Print, parse};
use serde_json::{Value, json};
pub(crate) use stair_org::kinds::Kind;
use stair_wire::ErrorCode;
use stored::{ApplyFlags, apply, diff, link, list, pull, table};
use work::Workdir;

pub use app::{Sdk, added_env, exec, find_sdk, folder, is_app, old_plan, wants_session};
pub use reqwest::{Method, Url};

const DEFAULT_BY: &str = "stair-cli";

/// Said after a new secret whose hash the server has yet to read.
const HASH_DELAY_NOTE: &str =
    "note: a new token can take up to 30 seconds to work; until then the server answers 401";

const EXIT_REFUSED: i32 = 1;

const EXIT_USAGE: i32 = 2;

/// The wire prefix of a person's access token (P17.4). The Table API and `mcp` hold their own.
const ACCESS_TOKEN_PREFIX: &str = "stair-access.";

pub struct Env {
    pub url: String,
    pub token: String,
    pub by: String,
}

#[derive(Clone)]
pub enum Precondition {
    IfMatch(String),
    IfNoneMatch,
}

#[derive(Clone)]
pub struct HttpRequest {
    pub method: Method,
    pub url: Url,
    pub bearer: String,
    /// Sent as `Stair-By` when not empty. Plan sends none.
    pub by: String,
    pub precondition: Option<Precondition>,
    pub body: Option<String>,
}

pub struct HttpReply {
    pub status: u16,
    /// The `ETag` header as sent, quotes included.
    pub etag: Option<String>,
    pub body: String,
}

pub trait Http {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String>;
}

/// After a 401, gets a new token from the source once and retries once; a second 401 is the answer.
pub struct Reauth<'a> {
    pub inner: &'a dyn Http,
    pub source: &'a profile::Source,
    pub issuer: &'a dyn device::Issuer,
}

impl Http for Reauth<'_> {
    fn send(&self, r: HttpRequest) -> Result<HttpReply, String> {
        let reply = self.inner.send(r.clone())?;
        if reply.status != 401 {
            return Ok(reply);
        }
        match self.source.renew(self.issuer) {
            Some(bearer) => self.inner.send(HttpRequest {
                bearer: bearer?,
                ..r
            }),
            None => Ok(reply),
        }
    }
}

/// Asks the person at the terminal. `None` when standard input is not a terminal.
pub trait Console {
    fn confirm(&self, question: &str) -> Option<bool>;
    /// True when output goes to a terminal: tables and color instead of CSV.
    fn stdout_is_terminal(&self) -> bool {
        false
    }
    /// True when a person can be asked to pick from a list.
    fn interactive(&self) -> bool {
        false
    }
    /// One of `items`, each a label and a hint; `initial` is highlighted. `None` when cancelled.
    fn select(
        &self,
        _prompt: &str,
        _items: &[(String, String)],
        _initial: Option<usize>,
    ) -> Option<usize> {
        None
    }
    /// The name the saved sign-in holds for project `id`.
    fn project_name(&self, _id: &str) -> Option<String> {
        None
    }
}

pub struct Failure {
    exit: i32,
    /// The server's error code, when it sent one (D5).
    code: Option<String>,
    message: String,
}

impl Failure {
    /// The `--json` form on stderr.
    pub fn json(&self) -> String {
        let code = self.code.as_deref().unwrap_or(if self.exit == EXIT_USAGE {
            "usage"
        } else {
            "refused"
        });
        json!({ "error": { "code": code, "message": self.message.trim_end() } }).to_string()
    }

    pub fn exit_code(&self) -> i32 {
        self.exit
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message.trim_end())
    }
}

pub(crate) fn usage(message: impl Into<String>) -> Failure {
    Failure {
        exit: EXIT_USAGE,
        code: None,
        message: message.into(),
    }
}

pub(crate) fn refused(message: impl Into<String>) -> Failure {
    Failure {
        exit: EXIT_REFUSED,
        code: None,
        message: message.into(),
    }
}

/// A refusal with the server's text and its error code.
pub(crate) fn server_refusal(status: u16, body: &str, org: &str) -> Failure {
    Failure {
        code: serde_json::from_str::<Value>(body)
            .ok()
            .and_then(|body| body["code"].as_str().map(str::to_owned)),
        ..refused(query::failure_text(status, body, org))
    }
}

/// `text`, or `value` with `--json`.
pub(crate) fn emit(out: &mut dyn Write, as_json: bool, text: &str, value: impl FnOnce() -> Value) {
    if as_json {
        writeln!(out, "{}", value()).ok();
    } else {
        writeln!(out, "{text}").ok();
    }
}

/// The old value form of `--json` on the commands that took an object, now `--spec` (D5).
fn old_json_input(args: &[String]) -> bool {
    let takes_spec = args.iter().any(|a| a == "add" || a == "sources");
    takes_spec
        && args
            .windows(2)
            .any(|pair| pair[0] == "--json" && (pair[1] == "-" || pair[1].starts_with(['{', '['])))
}

/// Takes `--json` out of `args`; true when it was there.
pub fn take_json(args: &mut Vec<String>) -> bool {
    let before = args.len();
    args.retain(|arg| arg != "--json");
    args.len() != before
}

pub fn run(
    args: &[String],
    env: &dyn Fn(&str) -> Option<String>,
    dir: &Path,
    out: &mut dyn Write,
    err: &mut dyn Write,
    http: &dyn Http,
    console: &dyn Console,
) -> i32 {
    let mut words = args.to_vec();
    let old_input = old_json_input(&words);
    let as_json = take_json(&mut words);
    let outcome = if old_input {
        Err(usage(
            "`--json <object>` is now `--spec <object>`; `--json` asks for machine output",
        ))
    } else {
        execute(words, env, dir, out, err, http, console, as_json)
    };
    match outcome {
        Ok(()) => 0,
        Err(failure) => {
            if as_json {
                writeln!(err, "{}", failure.json()).ok();
            } else {
                writeln!(err, "{}", failure.message.trim_end()).ok();
            }
            failure.exit
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn execute(
    mut args: Vec<String>,
    env: &dyn Fn(&str) -> Option<String>,
    dir: &Path,
    out: &mut dyn Write,
    err: &mut dyn Write,
    http: &dyn Http,
    console: &dyn Console,
    as_json: bool,
) -> Result<(), Failure> {
    // Help is answered first, so `--help` after any verb never reads or writes anything.
    if let Some(text) = help_answer(&args, as_json) {
        write!(out, "{text}").ok();
        return Ok(());
    }
    if let Some(version) = version_line(&args) {
        emit(
            out,
            as_json,
            &version,
            || json!({ "version": env!("CARGO_PKG_VERSION") }),
        );
        return Ok(());
    }
    for arg in &mut args {
        if arg == "-y" {
            "--yes".clone_into(arg);
        }
    }
    command::expand_aliases(&mut args);
    let chosen = take_project(&mut args, env, http)?;
    let work = Workdir::new(dir);
    // The last source of a project: the one a single-org server serves, asked at most once.
    let served = OnceCell::new();
    let configured = |key: &str| match &chosen {
        Some(project) if key == "STAIR_PROJECT" => Some(project.id.clone()),
        _ => env(key),
    };
    let env = |key: &str| {
        configured(key).or_else(|| {
            if key != "STAIR_ORG" || work.linked().is_some() {
                return None;
            }
            served.get_or_init(|| served_org(&configured, http)).clone()
        })
    };
    let env = &env;
    let subcommand = args.get(2).map(String::as_str);
    if let Some(verb) = args.get(1).filter(|verb| {
        matches!(verb.as_str(), "query" | "describe" | "tables" | "head")
            && !(verb.as_str() == "tables" && matches!(subcommand, Some("retire" | "purge")))
    }) {
        return query::command(verb, &args[2..], env, dir, out, http, console, as_json);
    }
    if args.get(1).is_some_and(|verb| verb == "gen") {
        return r#gen::command(&args[2..], env, dir, out, http, as_json);
    }
    let words: Vec<&str> = args.iter().skip(1).map(String::as_str).collect();
    let destructive = command::destructive(&words);
    let asked = words.join(" ");
    let mut yes = false;
    if destructive {
        let before = args.len();
        args.retain(|arg| arg != "--yes");
        yes = args.len() != before;
    }
    let command = parse(&args)?;
    let other = command.named_project().zip(chosen.as_ref());
    if let Some((argument, flag)) = other
        && argument != flag.id
        && !matches!(command, Command::Link { .. })
    {
        return Err(usage(
            "--project and the project argument differ: give one of them",
        ));
    }
    // D6: a command that writes says which project first.
    if let Some(id) = written_project(&command, &work, env)? {
        let label = chosen
            .as_ref()
            .filter(|project| project.id == id)
            .map(project::Project::label)
            .or_else(|| console.project_name(&id))
            .map_or_else(|| id.clone(), |name| query::visible(&name));
        writeln!(err, "project: {label}").ok();
    }
    if destructive && !yes {
        confirm(console, &asked)?;
    }
    match command {
        Command::Link { reference } => {
            let conn = connect(env)?;
            let id = match (reference, &chosen) {
                (None, Some(project)) => project.id.clone(),
                (Some(reference), chosen) => {
                    let id = resolve_served(&conn, http, &reference)?.id;
                    if chosen.as_ref().is_some_and(|project| project.id != id) {
                        return Err(usage(
                            "--project and the project argument differ: give one of them",
                        ));
                    }
                    id
                }
                (None, None) => pick_link(&conn, http, dir, console)?,
            };
            link(&conn, &work, http, out, &id, as_json)
        }
        Command::Projects => {
            let conn = connect(env)?;
            let mut listing =
                project::list(&conn, http).map_err(|unlisted| refused(unlisted.reason()))?;
            // Only a mark on the list: the server is not asked for it.
            let current = work.org(None, &configured).ok();
            // The list holds the organization's projects and your own; one you were added to
            // elsewhere is in neither, yet the server answers for it.
            if let Some(id) = current
                .as_deref()
                .filter(|id| listing.projects.iter().all(|p| p.id != *id))
                && profile::check(&conn.url, &conn.token, id, http).is_ok()
            {
                listing.projects.push(project::Project {
                    id: id.to_owned(),
                    name: None,
                });
            }
            if listing.projects.is_empty()
                && listing.unavailable.is_empty()
                && let Ok(identity) = project::identity(&conn, http)
            {
                writeln!(
                    err,
                    "note: no projects listed. {}. A project from another organization works \
                     by id: stair login <project-id>",
                    project::signed_in(&identity)
                )
                .ok();
            }
            let is_current = |id: &str| current.as_deref() == Some(id);
            if as_json {
                let projects: Vec<Value> = listing
                    .projects
                    .iter()
                    .map(|p| json!({ "id": p.id, "name": p.name, "current": is_current(&p.id) }))
                    .collect();
                let body = json!({ "projects": projects, "unavailable": listing.unavailable });
                writeln!(out, "{body}").ok();
                return Ok(());
            }
            let cells: Vec<Vec<String>> = listing
                .projects
                .iter()
                .map(|project| {
                    let mark = if is_current(&project.id) { "*" } else { "" };
                    vec![project.label(), project.id.clone(), mark.to_owned()]
                })
                .collect();
            if !listing.unavailable.is_empty() {
                writeln!(
                    err,
                    "note: unavailable right now, so not listed: {}",
                    listing.unavailable.join(", ")
                )
                .ok();
            }
            write!(
                out,
                "{}",
                render::table(&["PROJECT", "ID", "CURRENT"], &cells)
            )
            .ok();
            Ok(())
        }
        Command::Pull { org, force } => {
            let org = work.org(org.as_deref(), env)?;
            pull(&connect(env)?, &work, http, out, &org, force, as_json)
        }
        Command::Add(rest) => {
            let org = work.org(None, env)?;
            edit::add(&work, &org, &rest)?;
            if as_json {
                writeln!(out, "{}", json!({ "ok": true })).ok();
            }
            Ok(())
        }
        Command::Remove { kind, name } => {
            let org = work.org(None, env)?;
            edit::remove(&work, &org, kind, &name)?;
            if as_json {
                writeln!(out, "{}", json!({ "ok": true })).ok();
            }
            Ok(())
        }
        Command::ConfigList { kind } => {
            let org = work.org(None, env)?;
            list(&connect(env)?, http, out, &org, kind.as_deref(), as_json)
        }
        Command::Diff { org, new } => {
            let org = work.org(org.as_deref(), env)?;
            diff(&connect(env)?, &work, http, out, &org, new, as_json)
        }
        Command::Apply { org, new, yes } => {
            let org = work.org(org.as_deref(), env)?;
            let flags = ApplyFlags {
                new,
                yes,
                json: as_json,
            };
            apply(&connect(env)?, &work, http, out, console, &org, flags)
        }
        Command::Retire {
            org,
            label,
            table_id,
        } => table(&connect(env)?, http, out, &org, &label, &table_id, "retire"),
        Command::Purge {
            org,
            label,
            table_id,
        } => table(&connect(env)?, http, out, &org, &label, &table_id, "purge"),
        Command::Destroy { org } => {
            let request = request(&connect(env)?, Method::POST, &[&org, "destroy"], None, None)?;
            let reply = send(http, request)?;
            writeln!(out, "{}", succeeded(reply, &org)?.body.trim_end()).ok();
            Ok(())
        }
        Command::Whoami { org } => {
            let Some(org) = work.chosen(org.as_deref(), env)? else {
                let conn = connect(env)?;
                let mut body = project::identity(&conn, http)?;
                let listing =
                    project::list(&conn, http).map_err(|unlisted| refused(unlisted.reason()))?;
                body["projects"] = listing
                    .projects
                    .iter()
                    .map(|p| json!({ "id": p.id, "name": p.name }))
                    .collect();
                writeln!(out, "{body}").ok();
                return Ok(());
            };
            let request = request(&connect(env)?, Method::GET, &[&org, "whoami"], None, None)?;
            writeln!(
                out,
                "{}",
                succeeded(send(http, request)?, &org)?.body.trim_end()
            )
            .ok();
            Ok(())
        }
        Command::Database { org, change } => {
            let org = work.org(org.as_deref(), env)?;
            let db = db::Db {
                conn: &connect(env)?,
                http,
                out,
                err,
                org: &org,
                as_json,
            };
            match change {
                None => db.show(),
                Some(yes) => db.change_password(console, yes),
            }
        }
        Command::Usage { org, query } => {
            let org = work.org(org.as_deref(), env)?;
            let mut request = request_at(
                &connect(env)?,
                Method::GET,
                &["orgs", &org, "usage"],
                None,
                None,
            )?;
            request.url.query_pairs_mut().extend_pairs(query);
            writeln!(
                out,
                "{}",
                succeeded(send(http, request)?, &org)?.body.trim_end()
            )
            .ok();
            Ok(())
        }
        Command::Call {
            org,
            from_root,
            method,
            path,
            query,
            body,
            print,
        } => {
            let org = if from_root {
                String::new()
            } else {
                work.org(org.as_deref(), env)?
            };
            let mut segments = if from_root {
                Vec::new()
            } else {
                vec!["orgs", org.as_str()]
            };
            segments.extend(path.iter().map(String::as_str));
            let mut request = request_at(&connect(env)?, method, &segments, None, body)?;
            // An untouched URL keeps no `?`.
            if !query.is_empty() {
                request.url.query_pairs_mut().extend_pairs(query);
            }
            let reply = accepted(send(http, request)?, &org)?;
            let text = match print {
                _ if as_json && !reply.body.trim().is_empty() => reply.body.trim_end().to_owned(),
                _ if as_json => json!({ "ok": true }).to_string(),
                Print::Ok => "ok".to_owned(),
                Print::Body => reply.body.trim_end().to_owned(),
                Print::Run => render::run(&json(&reply.body)?).trim_end().to_owned(),
                Print::AccessToken | Print::HashedToken => token_of(&reply.body)?,
            };
            writeln!(out, "{text}").ok();
            // Notes go to stderr, so a piped token stays alone on stdout.
            if matches!(print, Print::AccessToken) && !as_json {
                let issued = json(&reply.body)?;
                for (label, key) in [("id", "id"), ("expires", "expires_at")] {
                    let value = issued[key].as_str().unwrap_or_default();
                    writeln!(err, "{label}: {}", query::visible(value)).ok();
                }
            }
            if matches!(print, Print::HashedToken) {
                writeln!(err, "{HASH_DELAY_NOTE}").ok();
                if let Some(next) = json(&reply.body)?["next"].as_str() {
                    writeln!(err, "next: {}", query::visible(next)).ok();
                }
            }
            Ok(())
        }
        Command::KeyCreate {
            org,
            name,
            body,
            reads,
        } => {
            let org = work.org(org.as_deref(), env)?;
            let conn = connect(env)?;
            let path = [org.as_str(), "service-tokens"];
            let create = request(&conn, Method::POST, &path, None, Some(body))?;
            let reply = accepted(send(http, create)?, &org)?;
            // Printed before the grants: the token is shown once, whatever a grant answers.
            let token = token_of(&reply.body)?;
            emit(out, as_json, &token, || json!({ "token": token }));
            writeln!(err, "{HASH_DELAY_NOTE}").ok();
            let principal = format!("service:{name}");
            for table in reads {
                let path = [org.as_str(), "access", "tables", &table, &principal];
                let body = json!({ "right": "reader" }).to_string();
                request(&conn, Method::PUT, &path, None, Some(body))
                    .and_then(|grant| accepted(send(http, grant)?, &org))
                    .map_err(|failure| {
                        refused(format!(
                            "key {name} exists and its token is above, but the grant on {table} failed: {}\n\
                             retry: stair access table set {table} {principal} reader",
                            failure.message
                        ))
                    })?;
            }
            Ok(())
        }
    }
}

/// The project a command changes on the server; `None` when it only reads.
fn written_project(
    command: &Command,
    work: &Workdir,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<String>, Failure> {
    let named = match command {
        Command::Apply { org, .. }
        | Command::KeyCreate { org, .. }
        | Command::Database {
            org,
            change: Some(_),
        } => org.as_deref(),
        Command::Retire { org, .. } | Command::Purge { org, .. } | Command::Destroy { org } => {
            Some(org.as_str())
        }
        Command::Call {
            org,
            from_root: false,
            method,
            path,
            ..
        } if *method != Method::GET && path.last().is_none_or(|leaf| leaf != "previews") => {
            org.as_deref()
        }
        _ => return Ok(None),
    };
    work.org(named, env).map(Some)
}

/// D5: a destructive command asks at a terminal, and needs `--yes` without one.
fn confirm(console: &dyn Console, what: &str) -> Result<(), Failure> {
    match console.confirm(&format!("`stair {what}` cannot be undone. Continue?")) {
        Some(true) => Ok(()),
        Some(false) => Err(refused("declined; nothing was sent")),
        None => Err(usage(
            "this command needs --yes without a terminal; nothing was sent",
        )),
    }
}

/// `link` with no project: the person picks, starting on `stair.json`'s `org`, which is never
/// used without them (D6).
fn pick_link(
    conn: &Env,
    http: &dyn Http,
    dir: &Path,
    console: &dyn Console,
) -> Result<String, Failure> {
    const NAME_ONE: &str = "name the project: stair link <project>";
    if !console.interactive() {
        return Err(usage(NAME_ONE));
    }
    let listing = project::list(conn, http).map_err(|unlisted| refused(unlisted.reason()))?;
    let offered = std::fs::read_to_string(dir.join("stair.json"))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok())
        .and_then(|file| file["org"].as_str().map(str::to_owned));
    let initial = listing
        .projects
        .iter()
        .position(|p| Some(&p.id) == offered.as_ref());
    let items: Vec<(String, String)> = listing
        .projects
        .iter()
        .enumerate()
        .map(|(index, p)| {
            let from_file = if initial == Some(index) {
                " [stair.json]"
            } else {
                ""
            };
            (p.label(), format!("{}{from_file}", p.id))
        })
        .collect();
    if items.is_empty() {
        return Err(refused(format!("no projects listed; {NAME_ONE}")));
    }
    console
        .select("Select the project for this folder", &items, initial)
        .and_then(|picked| listing.projects.get(picked))
        .map(|p| p.id.clone())
        .ok_or_else(|| refused("no project chosen"))
}

fn token_of(body: &str) -> Result<String, Failure> {
    Ok(json(body)?["token"]
        .as_str()
        .ok_or_else(|| refused("the reply carries no token"))?
        .to_owned())
}

/// The reply of an access, group, key or token route: any 2xx.
fn accepted(reply: HttpReply, org: &str) -> Result<HttpReply, Failure> {
    if (200..300).contains(&reply.status) {
        Ok(reply)
    } else {
        Err(server_refusal(reply.status, &reply.body, org))
    }
}

/// The help that `args` ask for, if any: `help [command]`, or `-h` or `--help` anywhere.
pub fn help_answer(args: &[String], as_json: bool) -> Option<String> {
    let flag = |arg: &String| matches!(arg.as_str(), "-h" | "--help" | "-help");
    let asked = args.get(1).is_some_and(|verb| verb == "help") || args.iter().skip(1).any(flag);
    if !asked {
        return None;
    }
    if as_json {
        return Some(format!("{}\n", command::help_json()));
    }
    let words: Vec<&str> = args
        .iter()
        .skip(1)
        .map(String::as_str)
        .filter(|word| !word.starts_with('-') && *word != "help")
        .collect();
    Some(command::help(&words))
}

/// The project of `project use [project]`; `None` shows the current one. A flag, a
/// second word and `list` are refused, so none of them is ever taken as a project.
pub fn use_target(rest: &[String]) -> Result<Option<&str>, String> {
    match rest {
        [] => Ok(None),
        [word] if word == "list" => Err("to list your projects: stair project list".to_owned()),
        [reference] if !reference.starts_with('-') => Ok(Some(reference)),
        _ => Err("usage: stair project use [<project>]".to_owned()),
    }
}

/// The answer to `stair --version`, `-V` or `version`.
pub fn version_line(args: &[String]) -> Option<String> {
    matches!(args.get(1)?.as_str(), "--version" | "-V" | "version")
        .then(|| format!("stair {}", env!("CARGO_PKG_VERSION")))
}

/// Takes `--project <name|id>` out of `args` and returns its id, which every verb then reads
/// as the chosen project. `access-token create` keeps its own flag, with the id as its value.
pub fn take_project(
    args: &mut Vec<String>,
    env: &dyn Fn(&str) -> Option<String>,
    http: &dyn Http,
) -> Result<Option<project::Project>, Failure> {
    let Some(at) = args.iter().position(|arg| arg == "--project") else {
        return Ok(None);
    };
    let reference = args
        .get(at + 1)
        .filter(|value| !value.starts_with('-'))
        .ok_or_else(|| usage("--project needs a project name or id"))?;
    if args.iter().any(|arg| arg == "--org") {
        return Err(usage("give --project or --org, not both"));
    }
    let in_place = args.get(1).is_some_and(|verb| verb == "access-token");
    if in_place {
        // A mistyped command is refused before the lookup asks the server.
        parse(args)?;
    }
    let project = resolve_served(&connect(env)?, http, reference)?;
    if in_place {
        args[at + 1] = project.id;
        return Ok(None);
    }
    args.drain(at..at + 2);
    Ok(Some(project))
}

/// The project a single-org server serves, from `GET /v1/instance` (P13.7 A4-D4). `None` when
/// the server is multi-org, serves none yet, or does not answer: it refuses a project token and
/// a deploy key there.
pub fn served_org(env: &dyn Fn(&str) -> Option<String>, http: &dyn Http) -> Option<String> {
    // No token is needed when the server's auth is off.
    let conn = Env {
        url: env("STAIR_URL")?,
        token: env("STAIR_TOKEN").unwrap_or_default(),
        by: String::new(),
    };
    let request = request_at(&conn, Method::GET, &["instance"], None, None).ok()?;
    let reply = http.send(request).ok().filter(|r| r.status == 200)?;
    let body = json(&reply.body).ok()?;
    if body["single_org"] != true {
        return None;
    }
    // It names a working file, so it is checked like any other project id.
    work::valid(body["org"].as_str()?).ok()
}

/// [`project::resolve`]; when it fails on a single-org server, the refusal names the project
/// that server serves (A4-D10).
fn resolve_served(
    conn: &Env,
    http: &dyn Http,
    reference: &str,
) -> Result<project::Project, Failure> {
    project::resolve(conn, http, reference).map_err(|failure| {
        let env = |key: &str| match key {
            "STAIR_URL" => Some(conn.url.clone()),
            "STAIR_TOKEN" => Some(conn.token.clone()),
            _ => None,
        };
        let Some(served) = served_org(&env, http).filter(|org| org != reference) else {
            return failure;
        };
        let code = ErrorCode::InstanceBound.as_str();
        Failure {
            code: Some(code.to_owned()),
            ..refused(format!(
                "{code}: This installation serves org `{served}`. Running more orgs needs stair Enterprise."
            ))
        }
    })
}

/// The help text of `stair --help`.
pub fn help() -> String {
    command::help(&[])
}

fn connect(env: &dyn Fn(&str) -> Option<String>) -> Result<Env, Failure> {
    let required = |key: &str| env(key).ok_or_else(|| usage(format!("{key} is required")));
    Ok(Env {
        url: required("STAIR_URL")?,
        token: required("STAIR_TOKEN")?,
        by: env("STAIR_BY").unwrap_or_else(|| DEFAULT_BY.to_owned()),
    })
}

/// The org segment goes through `path_segments_mut`, so it is percent-encoded.
fn request(
    env: &Env,
    method: Method,
    org_path: &[&str],
    precondition: Option<Precondition>,
    body: Option<String>,
) -> Result<HttpRequest, Failure> {
    let segments = [&["orgs"], org_path].concat();
    request_at(env, method, &segments, precondition, body)
}

/// A request to `/v1/<segments>`, each segment percent-encoded.
fn request_at(
    env: &Env,
    method: Method,
    segments: &[&str],
    precondition: Option<Precondition>,
    body: Option<String>,
) -> Result<HttpRequest, Failure> {
    let mut url = Url::parse(&env.url).map_err(|error| usage(format!("STAIR_URL: {error}")))?;
    url.path_segments_mut()
        .map_err(|()| usage("STAIR_URL cannot carry a path"))?
        .pop_if_empty()
        .push("v1")
        .extend(segments);
    Ok(HttpRequest {
        method,
        url,
        bearer: env.token.clone(),
        by: env.by.clone(),
        precondition,
        body,
    })
}

fn send(http: &dyn Http, request: HttpRequest) -> Result<HttpReply, Failure> {
    http.send(request).map_err(refused)
}

/// The reply when it is a 200; else the refusal text. `org` is the org used, or empty.
fn succeeded(reply: HttpReply, org: &str) -> Result<HttpReply, Failure> {
    if reply.status == 200 {
        Ok(reply)
    } else {
        Err(server_refusal(reply.status, &reply.body, org))
    }
}

fn json(body: &str) -> Result<Value, Failure> {
    serde_json::from_str(body).map_err(|_| refused("the server sent no JSON"))
}

fn rows<'a>(body: &'a Value, key: &str) -> &'a [Value] {
    match body[key].as_array() {
        Some(items) => items.as_slice(),
        None => &[],
    }
}
