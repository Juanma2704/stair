// SPDX-License-Identifier: Apache-2.0
//! Argument words to a [`Command`]. Nothing here reads a file or sends a request.

use serde_json::{Value, json};
use stair_org::kinds::Kind;

use crate::{Failure, Method, command, edit, runs, sources, usage};

/// Said when the words fit no form of the command.
pub(crate) const USAGE: &str = "unexpected arguments: run `stair help <command>`";

#[derive(Clone, Copy)]
pub(crate) enum Output {
    Text,
    Json,
}

pub(crate) enum Command {
    /// `link [project]`: a name or an id; without one the person picks.
    Link {
        reference: Option<String>,
    },
    Projects,
    Pull {
        org: Option<String>,
        force: bool,
    },
    Add(Vec<String>),
    Remove {
        kind: Kind,
        name: String,
    },
    ConfigList {
        kind: Option<String>,
    },
    Diff {
        org: Option<String>,
        new: bool,
    },
    Apply {
        org: Option<String>,
        new: bool,
        yes: bool,
    },
    Retire {
        org: String,
        label: String,
        table_id: String,
    },
    Purge {
        org: String,
        label: String,
        table_id: String,
    },
    Destroy {
        org: String,
    },
    Whoami {
        org: Option<String>,
    },
    /// `db`: the project's connection string. `change` is `db password`, with its `--yes`.
    Database {
        org: Option<String>,
        change: Option<bool>,
    },
    /// `GET …/usage` with the flags as the query.
    Usage {
        org: Option<String>,
        query: Vec<(&'static str, String)>,
    },
    /// One request of the access, group, service-token, API key or access-token routes.
    Call {
        org: Option<String>,
        /// `path` starts at `/v1`, not at `/v1/orgs/{org}`: no org is needed.
        from_root: bool,
        method: Method,
        path: Vec<String>,
        query: Vec<(&'static str, String)>,
        body: Option<String>,
        print: Print,
    },
    /// `token create --read`: the key, then one `reader` grant per `--read` table.
    KeyCreate {
        org: Option<String>,
        name: String,
        body: String,
        reads: Vec<String>,
    },
}

/// What a successful [`Command::Call`] prints.
#[derive(Clone, Copy)]
pub(crate) enum Print {
    Ok,
    /// The reply's `token` alone, so it can be piped, with its id and expiry as a note.
    AccessToken,
    /// The `token` of a service token or deploy key, alone. The server takes it up on its next hash
    /// refresh, so a note says to wait.
    HashedToken,
    /// The reply body, as `whoami` does.
    Body,
    /// One run, as `render::run` writes it.
    Run,
}

impl Command {
    /// The project given as an argument of the verb.
    pub(crate) fn named_project(&self) -> Option<&str> {
        match self {
            Command::Link { reference } => reference.as_deref(),
            Command::Pull { org, .. } | Command::Diff { org, .. } | Command::Apply { org, .. } => {
                org.as_deref()
            }
            Command::Retire { org, .. } | Command::Purge { org, .. } | Command::Destroy { org } => {
                Some(org)
            }
            _ => None,
        }
    }
}

pub(crate) fn parse(args: &[String]) -> Result<Command, Failure> {
    let words: Vec<&str> = args.iter().skip(1).map(String::as_str).collect();
    if let Some(message) = command::renamed(&words) {
        return Err(usage(message));
    }
    let Some((&verb, rest)) = words.split_first() else {
        return Err(usage("no command: run `stair help`"));
    };
    match verb {
        "link" => match rest {
            [] => Ok(Command::Link { reference: None }),
            [reference] if !reference.starts_with('-') => Ok(Command::Link {
                reference: Some((*reference).to_owned()),
            }),
            _ => Err(usage("usage: stair link [<project>]")),
        },
        "project" => match rest {
            ["list"] => Ok(Command::Projects),
            ["delete", org] if !org.starts_with('-') => Ok(Command::Destroy {
                org: (*org).to_owned(),
            }),
            _ => Err(usage(
                "usage: stair project list | use [<project>] | delete <id> [--yes]",
            )),
        },
        "config" => config(rest),
        "tables" => match rest {
            [verb @ ("retire" | "purge"), flags @ ..] => {
                let [org, label, table_id] = split(flags, &[])?.exactly::<3>()?;
                Ok(if *verb == "retire" {
                    Command::Retire {
                        org,
                        label,
                        table_id,
                    }
                } else {
                    Command::Purge {
                        org,
                        label,
                        table_id,
                    }
                })
            }
            _ => Err(usage(USAGE)),
        },
        "whoami" => match rest {
            [] => Ok(Command::Whoami { org: None }),
            ["--org", org] => Ok(Command::Whoami {
                org: Some((*org).to_owned()),
            }),
            _ => Err(usage("usage: stair whoami [--org o]")),
        },
        "usage" => usage_flags(rest),
        "db" => {
            let (words, org) = org_flag(rest);
            let change = match words.as_slice() {
                [] => None,
                ["password"] => Some(false),
                ["password", "--yes"] => Some(true),
                _ => return Err(usage("usage: stair db [password [--yes]] [--org o]")),
            };
            Ok(Command::Database { org, change })
        }
        "access" => access(rest),
        "group" => group(rest),
        "settings" => settings(rest),
        "token" => token(rest),
        "deploy-key" => deploy_key(rest),
        "access-token" => access_token(rest),
        "sources" => sources::parse(rest),
        "schedules" => runs::schedules(rest),
        "runs" => runs::parse(rest),
        // An app command gets here only with a flag of this binary in front of it.
        _ if command::runs(&[verb]) == Some(command::Runs::App) => Err(usage(format!(
            "`{verb}` runs in your app's SDK: write it first, as `stair {verb} …`; --json and \
             --project are not on app commands yet"
        ))),
        _ => Err(usage(format!("unknown command `{verb}`: run `stair help`"))),
    }
}

/// `config pull|add|remove|list|diff|apply`: the stored config and its working file.
fn config(rest: &[&str]) -> Result<Command, Failure> {
    const CONFIG_USAGE: &str =
        "usage: stair config pull|add|remove|list|diff|apply: see `stair help config`";
    let Some((&verb, rest)) = rest.split_first() else {
        return Err(usage(CONFIG_USAGE));
    };
    if matches!(verb, "list" | "diff") && rest.contains(&"--output") {
        return Err(usage("--output is gone here: use --json"));
    }
    match verb {
        "add" => Ok(Command::Add(
            rest.iter().map(|&word| word.to_owned()).collect(),
        )),
        "remove" => match rest {
            [kind, name] => Ok(Command::Remove {
                kind: edit::kind_of(kind)?,
                name: (*name).to_owned(),
            }),
            _ => Err(usage("usage: stair config remove <kind> <name>")),
        },
        "pull" => {
            let args = split(rest, &["--force"])?;
            let force = args.has("--force");
            Ok(Command::Pull {
                org: at_most_one(args.positional)?,
                force,
            })
        }
        "list" => {
            if matches!(rest, ["orgs" | "projects"]) {
                return Err(usage("to list projects: stair project list"));
            }
            let kind = at_most_one(split(rest, &[])?.positional)?;
            if let Some(word) = &kind {
                edit::kind_of(word)?;
            }
            Ok(Command::ConfigList { kind })
        }
        "diff" => {
            let args = split(rest, &["--new"])?;
            let new = args.has("--new");
            Ok(Command::Diff {
                org: at_most_one(args.positional)?,
                new,
            })
        }
        "apply" => {
            let args = split(rest, &["--new", "--yes"])?;
            let (new, yes) = (args.has("--new"), args.has("--yes"));
            Ok(Command::Apply {
                org: at_most_one(args.positional)?,
                new,
                yes,
            })
        }
        _ => Err(usage(CONFIG_USAGE)),
    }
}

/// Removes `--org <o>` from the words and returns it.
pub(crate) fn org_flag<'a>(rest: &[&'a str]) -> (Vec<&'a str>, Option<String>) {
    let mut words = rest.to_vec();
    let org = match words.iter().position(|word| *word == "--org") {
        Some(at) if at + 1 < words.len() => {
            let org = words[at + 1].to_owned();
            words.drain(at..at + 2);
            Some(org)
        }
        _ => None,
    };
    (words, org)
}

/// A request of an org's routes: `path` under `/v1/orgs/{org}`.
pub(crate) fn call(
    org: Option<String>,
    method: Method,
    path: &[&str],
    body: Option<Value>,
    print: Print,
) -> Command {
    Command::Call {
        org,
        from_root: false,
        method,
        path: path.iter().map(|&segment| segment.to_owned()).collect(),
        query: Vec::new(),
        body: body.map(|body| body.to_string()),
        print,
    }
}

/// `access member|org|dataset|table|function <set|remove> …`: one PUT or DELETE of the D8 routes.
pub(crate) fn access(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    check_access_values(&words)?;
    let (method, path, body) = match words.as_slice() {
        ["member", "set", who, role] => (
            Method::PUT,
            vec!["members", who],
            Some(json!({ "role": role })),
        ),
        [
            "member",
            "set",
            who,
            role,
            "--group",
            group @ ("readers" | "writers"),
        ] => (
            Method::PUT,
            vec!["members", who],
            Some(json!({ "role": role, "group": group })),
        ),
        ["member", "remove", who] => (Method::DELETE, vec!["members", who], None),
        ["org" | "project", "set", who, right] => (
            Method::PUT,
            vec!["access", "org", who],
            Some(json!({ "right": right })),
        ),
        ["org" | "project", "remove", who] => (Method::DELETE, vec!["access", "org", who], None),
        ["dataset", "set", dataset, who, right] => (
            Method::PUT,
            vec!["access", "datasets", dataset, who],
            Some(json!({ "right": right })),
        ),
        ["dataset", "remove", dataset, who] => (
            Method::DELETE,
            vec!["access", "datasets", dataset, who],
            None,
        ),
        [kind @ ("table" | "function"), "set", name, who, right] => (
            Method::PUT,
            vec!["access", plural(kind), name, who],
            Some(json!({ "right": right })),
        ),
        [kind @ ("table" | "function"), "remove", name, who] => (
            Method::DELETE,
            vec!["access", plural(kind), name, who],
            None,
        ),
        _ => {
            return Err(usage(
                "usage: stair access member set <principal> <role> [--group readers|writers] | \
                 member remove <principal> | org set <principal> <right> | org remove <principal> | \
                 dataset set <dataset> <principal> <right> | dataset remove <dataset> <principal> | \
                 table|function set <name> <principal> <right> | table|function remove <name> <principal> [--org o]",
            ));
        }
    };
    Ok(call(org, method, &path, body, Print::Ok))
}

/// Refuses a role or right the server would refuse, naming the value and the choices.
pub(crate) fn check_access_values(words: &[&str]) -> Result<(), Failure> {
    const ROLES: &[&str] = &["admin", "member"];
    const SCOPE_RIGHTS: &[&str] = &["reader", "writer", "creator"];
    const OBJECT_RIGHTS: &[&str] = &["reader", "writer"];
    if let ["member", "set", who, ..] = words
        && who.starts_with("group:")
    {
        return Err(usage(format!(
            "roles are for people and services. Give {who} access instead:\n\
             stair access project set {who} reader|writer|creator\n\
             stair access dataset set <dataset> {who} reader|writer|creator\n\
             stair access table set <table> {who} reader|writer"
        )));
    }
    let (field, given, allowed) = match words {
        ["member", "set", _, role, ..] => ("role", role, ROLES),
        ["org" | "project", "set", _, right] | ["dataset", "set", _, _, right] => {
            ("right", right, SCOPE_RIGHTS)
        }
        ["table" | "function", "set", _, _, right] => ("right", right, OBJECT_RIGHTS),
        _ => return Ok(()),
    };
    if allowed.contains(given) {
        return Ok(());
    }
    let hint = if field == "role" {
        "\nto let a principal read: stair access member set <principal> member --group readers"
    } else {
        ""
    };
    Err(usage(format!(
        "{field} must be one of {}; got `{given}`{hint}",
        allowed.join(", ")
    )))
}

pub(crate) fn plural(kind: &str) -> &'static str {
    if kind == "table" {
        "tables"
    } else {
        "functions"
    }
}

/// `group <create|remove> <group>`, `group <add|remove-member> <group> <principal>`,
/// `group list [<group>]`.
pub(crate) fn group(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    let (method, path, print) = match words.as_slice() {
        ["create", group] => (Method::PUT, vec!["groups", group], Print::Ok),
        ["remove", group] => (Method::DELETE, vec!["groups", group], Print::Ok),
        ["add-member", group, who] => (
            Method::PUT,
            vec!["groups", group, "members", who],
            Print::Ok,
        ),
        ["remove-member", group, who] => (
            Method::DELETE,
            vec!["groups", group, "members", who],
            Print::Ok,
        ),
        ["list"] => (Method::GET, vec!["groups"], Print::Body),
        ["list", group] => (Method::GET, vec!["groups", group, "members"], Print::Body),
        _ => {
            return Err(usage(
                "usage: stair group create|remove <group> | add-member|remove-member <group> <principal> | \
                 list [<group>] [--org o]",
            ));
        }
    };
    Ok(call(org, method, &path, None, print))
}

/// `settings`, `settings key-limit <n>` (0 to 2147483647), `settings mcp on|off` (PD25).
pub(crate) fn settings(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    let (method, path, body, print) = match words.as_slice() {
        [] => (Method::GET, vec!["settings"], None, Print::Body),
        ["key-limit", limit] => match limit.parse::<u32>() {
            Ok(limit) if i32::try_from(limit).is_ok() => (
                Method::PUT,
                vec!["settings", "key-limit"],
                Some(json!({ "key_limit": limit })),
                Print::Ok,
            ),
            _ => return Err(usage(SETTINGS_USAGE)),
        },
        ["mcp", state @ ("on" | "off")] => (
            Method::PUT,
            vec!["settings", "mcp"],
            Some(json!({ "mcp": state })),
            Print::Ok,
        ),
        _ => return Err(usage(SETTINGS_USAGE)),
    };
    Ok(call(org, method, &path, body, print))
}

pub(crate) const SETTINGS_USAGE: &str =
    "usage: stair settings | settings key-limit <0 to 2147483647> | settings mcp on|off [--org o]";

/// `deploy-key create <name> | list | revoke <id>`, each `[--org o]` (P19.3 PD23): the org's
/// deploy keys, managed as its service tokens are.
pub(crate) fn deploy_key(rest: &[&str]) -> Result<Command, Failure> {
    let (words, org) = org_flag(rest);
    let (method, path, body, print) = match words.as_slice() {
        ["create", name] if !name.starts_with("--") => (
            Method::POST,
            vec!["deploy-keys"],
            Some(json!({ "name": name })),
            Print::HashedToken,
        ),
        ["list"] => (Method::GET, vec!["deploy-keys"], None, Print::Body),
        ["revoke", id] if !id.starts_with("--") => {
            (Method::DELETE, vec!["deploy-keys", id], None, Print::Ok)
        }
        _ => {
            return Err(usage(
                "usage: stair deploy-key create <name> | list | revoke <id> [--org o]",
            ));
        }
    };
    Ok(call(org, method, &path, body, print))
}

pub(crate) const ACCESS_TOKEN_USAGE: &str = "usage: stair access-token create <name> [--project <id>] [--expires <days>] | \
     list [--person <user id>] | revoke <id>";

/// `access-token create|list|revoke` (P17.4 D6). The server owns who may do what and the ranges.
pub(crate) fn access_token(rest: &[&str]) -> Result<Command, Failure> {
    let (method, id, query, body, print) = match rest {
        ["create", name, flags @ ..] if !name.starts_with('-') => (
            Method::POST,
            None,
            Vec::new(),
            Some(access_token_body(name, flags)?),
            Print::AccessToken,
        ),
        ["list"] => (Method::GET, None, Vec::new(), None, Print::Body),
        ["list", "--person", person] if !person.starts_with('-') => {
            let query = vec![("person", (*person).to_owned())];
            (Method::GET, None, query, None, Print::Body)
        }
        ["revoke", id] if !id.starts_with('-') => {
            (Method::DELETE, Some(*id), Vec::new(), None, Print::Ok)
        }
        _ => return Err(usage(ACCESS_TOKEN_USAGE)),
    };
    Ok(Command::Call {
        org: None,
        from_root: true,
        method,
        path: std::iter::once("access-tokens")
            .chain(id)
            .map(str::to_owned)
            .collect(),
        query,
        body: body.map(|body| body.to_string()),
        print,
    })
}

/// The create body. A key without its flag is left out: the server refuses `null`.
pub(crate) fn access_token_body(name: &str, mut flags: &[&str]) -> Result<Value, Failure> {
    let mut body = json!({ "name": name });
    loop {
        match flags {
            [] => return Ok(body),
            ["--project", project, rest @ ..]
                if body.get("project").is_none() && !project.starts_with('-') =>
            {
                body["project"] = json!(project);
                flags = rest;
            }
            ["--expires", days, rest @ ..] if body.get("expires_in_days").is_none() => {
                let days: u32 = days.parse().map_err(|_| usage(ACCESS_TOKEN_USAGE))?;
                body["expires_in_days"] = json!(days);
                flags = rest;
            }
            _ => return Err(usage(ACCESS_TOKEN_USAGE)),
        }
    }
}

/// `usage [--org o] [--from t] [--to t] [--granularity g] [--unit u]`: each flag is a query key.
pub(crate) fn usage_flags(rest: &[&str]) -> Result<Command, Failure> {
    const USAGE_USAGE: &str = "usage: stair usage [--org o] [--from t] [--to t] [--granularity hour|day|month] [--unit u]";
    let (words, org) = org_flag(rest);
    let mut query = Vec::new();
    for pair in words.chunks(2) {
        let [flag, value] = pair else {
            return Err(usage(USAGE_USAGE));
        };
        let key = match *flag {
            "--from" => "from",
            "--to" => "to",
            "--granularity" => "granularity",
            "--unit" => "unit",
            _ => return Err(usage(USAGE_USAGE)),
        };
        query.push((key, (*value).to_owned()));
    }
    Ok(Command::Usage { org, query })
}

/// `token create <name> --role admin|writer|reader [--read <table>]... [--org o]`,
/// `token create <name> --global`, the service tokens, and the API keys of an org (P13.10).
pub(crate) fn token(rest: &[&str]) -> Result<Command, Failure> {
    const TOKEN_USAGE: &str = "usage: stair token create <name> --role admin|writer|reader [--read <table>]... [--org o] | \
         token create <name> --global | token list | revoke <id> [--org o | --global] | \
         token add|secrets|access|remove <name> | token keys [--org o]";
    let (mut words, org) = org_flag(rest);
    let global = words.contains(&"--global");
    words.retain(|word| *word != "--global");
    let mut reads = Vec::new();
    while let Some(at) = words.iter().position(|word| *word == "--read") {
        match words.get(at + 1) {
            Some(table) if !table.starts_with('-') => reads.push((*table).to_owned()),
            _ => return Err(usage(TOKEN_USAGE)),
        }
        words.drain(at..at + 2);
    }
    let creating = words.first() == Some(&"create");
    if global && (org.is_some() || !matches!(words.first(), Some(&("create" | "list" | "revoke"))))
        || !reads.is_empty() && (global || !creating)
    {
        return Err(usage(TOKEN_USAGE));
    }
    let service_tokens = |id: Option<&str>| {
        std::iter::once("service-tokens")
            .chain(id)
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let (method, path, body, print) = match words.as_slice() {
        [
            "create",
            name,
            "--role",
            role @ ("admin" | "writer" | "reader"),
        ]
        | [
            "create",
            "--role",
            role @ ("admin" | "writer" | "reader"),
            name,
        ] if !global && !name.starts_with("--") => {
            let body = json!({ "name": name, "role": role });
            if !reads.is_empty() {
                return Ok(Command::KeyCreate {
                    org,
                    name: (*name).to_owned(),
                    body: body.to_string(),
                    reads,
                });
            }
            (
                Method::POST,
                service_tokens(None),
                Some(body),
                Print::HashedToken,
            )
        }
        ["create", name] if global && !name.starts_with("--") => (
            Method::POST,
            service_tokens(None),
            Some(json!({ "name": name })),
            Print::HashedToken,
        ),
        ["list"] => (Method::GET, service_tokens(None), None, Print::Body),
        ["revoke", id] if !id.starts_with('-') => {
            (Method::DELETE, service_tokens(Some(id)), None, Print::Ok)
        }
        ["add", name] if !name.starts_with('-') => (
            Method::POST,
            key_path(name, "secrets"),
            None,
            Print::HashedToken,
        ),
        [verb @ ("secrets" | "access"), name] if !name.starts_with('-') => {
            (Method::GET, key_path(name, verb), None, Print::Body)
        }
        ["keys"] => (Method::GET, vec!["api-keys".to_owned()], None, Print::Body),
        ["remove", name] if !name.starts_with('-') => (
            Method::DELETE,
            vec!["members".to_owned(), format!("service:{name}")],
            None,
            Print::Ok,
        ),
        _ => return Err(usage(TOKEN_USAGE)),
    };
    Ok(Command::Call {
        org,
        from_root: global,
        method,
        path,
        query: Vec::new(),
        body: body.map(|body| body.to_string()),
        print,
    })
}

/// `api-keys/{name}/{leaf}` under the org.
pub(crate) fn key_path(name: &str, leaf: &str) -> Vec<String> {
    ["api-keys", name, leaf].map(str::to_owned).to_vec()
}

/// The words of one verb: positional arguments and the switches it accepts.
pub(crate) struct Args {
    pub(crate) positional: Vec<String>,
    switches: Vec<String>,
}

impl Args {
    pub(crate) fn has(&self, switch: &str) -> bool {
        self.switches.iter().any(|seen| seen == switch)
    }

    pub(crate) fn exactly<const N: usize>(self) -> Result<[String; N], Failure> {
        <[String; N]>::try_from(self.positional).map_err(|_| usage(USAGE))
    }
}

pub(crate) fn split(rest: &[&str], switches: &[&str]) -> Result<Args, Failure> {
    let mut args = Args {
        positional: Vec::new(),
        switches: Vec::new(),
    };
    for &token in rest {
        if switches.contains(&token) {
            args.switches.push(token.to_owned());
        } else if token.starts_with("--") {
            return Err(usage(USAGE));
        } else {
            args.positional.push(token.to_owned());
        }
    }
    Ok(args)
}

pub(crate) fn at_most_one(mut positional: Vec<String>) -> Result<Option<String>, Failure> {
    match positional.len() {
        0 => Ok(None),
        1 => Ok(positional.pop()),
        _ => Err(usage(USAGE)),
    }
}

pub(crate) fn output(value: &str) -> Result<Output, Failure> {
    match value {
        "text" => Ok(Output::Text),
        "json" => Ok(Output::Json),
        _ => Err(usage("--output is text or json")),
    }
}
