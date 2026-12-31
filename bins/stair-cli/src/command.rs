// SPDX-License-Identifier: Apache-2.0
//! The command table (P19.8 D1). Help, `help --json` and unknown-command errors read it, and no
//! other list of command names exists.

use serde_json::{Value, json};

use crate::Kind;

/// Where a command runs.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Runs {
    /// In this binary.
    Native,
    /// In the project's `stairlabs`, on Node (D2).
    App,
}

pub(crate) struct Spec {
    pub path: &'static [&'static str],
    /// The words after `stair`, with every flag.
    pub usage: &'static str,
    pub summary: &'static str,
    pub runs: Runs,
}

const fn native(path: &'static [&'static str], usage: &'static str, summary: &'static str) -> Spec {
    Spec {
        path,
        usage,
        summary,
        runs: Runs::Native,
    }
}

const fn app(path: &'static [&'static str], usage: &'static str, summary: &'static str) -> Spec {
    Spec {
        path,
        usage,
        summary,
        runs: Runs::App,
    }
}

#[rustfmt::skip]
pub(crate) const COMMANDS: &[Spec] = &[
    app(&["new"], "new <folder>", "create an app from the starter"),
    app(&["init"], "init [--app <name>] [--org <org> | --organization <id>] [--dir <project>]", "add stair to an existing app"),
    app(&["dev"], "dev [--start \"<command>\"] [--lake] [--organization <id>] [--dir <project>]", "develop against a local or developer project"),
    app(&["test"], "test [--cmd \"<command>\"] [--dir <project>]", "run the app's tests on a local server of their own"),
    app(&["plan"], "plan [--allow-index-lock] [--confirm-destructive] [--dir <project>]", "preview what a deploy would change"),
    app(&["deploy"], "deploy [--cmd \"<build>\" | --as-admin] [--wait <seconds>] [--allow-index-lock] [--confirm-destructive] [--dir <project>]", "apply stair/ and build the app"),
    app(&["logs"], "logs [--dir <project>]", "follow the app's function log"),

    native(&["login"], "login [<project>] [--url u] [--token-stdin | --token-command '<cmd>' | --device-url u --token-url u --client-id id]", "sign in (opens the browser the first time) and pick a project"),
    native(&["logout"], "logout [profile]", "delete the saved sign-in"),
    native(&["whoami"], "whoami [--org o]", "the principal and its role in the project"),
    native(&["link"], "link [<project>]", "set this folder's project and pull its config"),
    native(&["project", "list"], "project list", "your projects, * on the current one"),
    native(&["project", "use"], "project use [<project>]", "set or show the default project of the sign-in"),
    native(&["project", "delete"], "project delete <id> [--yes]", "destroy a project"),

    native(&["db"], "db [password [--yes]] [--org o]", "the project's Postgres connection string (its admins)"),
    native(&["tables"], "tables [--org o]", "the project's tables"),
    native(&["tables", "retire"], "tables retire <id> <label> <table_id>", "retire a table; table_id is a UUID"),
    native(&["tables", "purge"], "tables purge <id> <label> <table_id> [--yes]", "delete the rows of a retired table"),
    native(&["describe"], "describe <table|function> [--org o] [--output table|csv|json|ndjson]", "columns, or arguments"),
    native(&["head"], "head <table> [-n rows] [--org o] [--output table|csv|json|ndjson] [-x]", "first rows of a table (default 10)"),
    native(&["query"], "query \"<sql>\" | -f <file|-> [--org o] [--output table|csv|json|ndjson] [--limit n] [-x]", "read-only SQL; a table on a terminal, CSV when piped"),
    native(&["sql"], "sql [--org o]", "SQL shell: \\dt \\d <t> \\x \\timing \\format <f> \\q"),
    native(&["gen", "types"], "gen types --lang ts|py --out <dir> [--check] [--org o]", "types for the project's tables and functions"),

    native(&["config", "pull"], "config pull [id] [--force]", "fetch the stored config into ./.stair/; keeps local edits unless --force"),
    native(&["config", "add"], "config add <kind> <name> [\"<sql>\"] [--set path=value]... [--spec <object>|-] [--returns <json>] [--params <json>] [--volatility <text>] [--replace]", "add an entry to the working file; sends nothing"),
    native(&["config", "remove"], "config remove <kind> <name>", "remove an entry from the working file"),
    native(&["config", "list"], "config list [kind]", "live state of the project's objects"),
    native(&["config", "diff"], "config diff [id] [--new]", "what the working file would change; sends nothing"),
    native(&["config", "apply"], "config apply [id] [--new] [--yes]", "diff, ask, then send the working file; --new for a project with no config"),

    native(&["access"], "access member set <principal> <role> [--group readers|writers] | member remove <principal> | project set <principal> <right> | project remove <principal> | dataset set <dataset> <principal> <right> | dataset remove <dataset> <principal> | table|function set <name> <principal> <right> | table|function remove <name> <principal> [--org o]", "members and rights; role: admin|member, right: reader|writer|creator"),
    native(&["group"], "group create|remove <group> | add-member|remove-member <group> <principal> | list [<group>] [--org o] [--yes]", "groups and their members"),
    native(&["settings"], "settings [key-limit <n> | mcp on|off] [--org o]", "the project's key limit and hosted MCP switch"),
    native(&["usage"], "usage [--org o] [--from t] [--to t] [--granularity hour|day|month] [--unit u]", "metered usage, as JSON"),

    native(&["token", "create"], "token create <name> --role admin|writer|reader [--read <table>]... [--org o] | token create <name> --global", "an API key or service token; prints its secret alone"),
    native(&["token"], "token list | revoke <id> [--org o | --global] [--yes] | token add|secrets|access|remove <name> | token keys [--org o]", "service tokens and API keys"),
    native(&["deploy-key"], "deploy-key create <name> | list | revoke <id> [--org o] [--yes]", "keys for `stair deploy`"),
    native(&["access-token"], "access-token create <name> [--project <name|id>] [--expires <days>] | list [--person <user id>] | revoke <id> [--yes]", "tokens that act as you, for an agent or CI"),

    native(&["sources"], "sources list | connectors | get <name> | create <name> --spec <object> | update <name> --spec <object> | delete <name> [--yes] | run <name> | pause <name> | resume <name> | preview --spec <object> | destinations list | destinations delete <id> [--yes] [--org o]", "connector sources (servers with the integration layer)"),
    native(&["schedules"], "schedules [--org o]", "each schedule and pipeline: next time and last run"),
    native(&["runs"], "runs list [--kind function|pipeline] [--status s] [--function f] [--pipeline p] [--view v] [--schedule s] [--since t] [--until t] [--limit n] [--offset n] | get <id> [--output text|json] | cancel <id> [--org o]", "function and pipeline runs"),

    native(&["help"], "help [<command>]", "this help, or one command"),
    native(&["--version"], "--version", "print the version (also -V, version)"),
];

/// The group of an old name, and what to run instead. `""` matches any second word.
const RENAMED: &[(&str, &str, &str)] = &[
    ("pull", "", "config pull"),
    ("add", "", "config add"),
    ("remove", "", "config remove"),
    ("ls", "orgs", "project list"),
    ("ls", "projects", "project list"),
    ("ls", "", "config list"),
    ("apply", "", "config apply"),
    ("projects", "", "project list"),
    ("use", "", "project use"),
    ("org", "", "project use"),
    ("switch", "", "link"),
    ("destroy", "", "project delete"),
    ("retire", "", "tables retire"),
    ("purge", "", "tables purge"),
    ("view", "", "head"),
    ("drop", "", "tables retire`, then `stair tables purge"),
    ("token", "mint", "token create"),
    ("deploy-key", "mint", "deploy-key create"),
];

/// The message for an old command name (D4), if `words` start with one.
pub(crate) fn renamed(words: &[&str]) -> Option<String> {
    let first = *words.first()?;
    let second = words.get(1).copied().unwrap_or_default();
    let (old, sub, new) = RENAMED
        .iter()
        .find(|(old, sub, _)| *old == first && (sub.is_empty() || *sub == second))?;
    let old = if sub.is_empty() {
        (*old).to_owned()
    } else {
        format!("{old} {sub}")
    };
    Some(format!("`stair {old}` is now `stair {new}`"))
}

/// Short forms, as `vercel` takes them: the words before, the short word, the full one.
const ALIASES: &[(&[&str], &str, &str)] = &[
    (&["project"], "ls", "list"),
    (&["project"], "rm", "delete"),
    (&["config"], "ls", "list"),
    (&["config"], "rm", "remove"),
    (&["token"], "ls", "list"),
    (&["token"], "rm", "remove"),
    (&["deploy-key"], "ls", "list"),
    (&["access-token"], "ls", "list"),
    (&["group"], "ls", "list"),
    (&["group"], "rm", "remove"),
    (&["sources"], "ls", "list"),
    (&["sources"], "rm", "delete"),
    (&["sources", "destinations"], "ls", "list"),
    (&["sources", "destinations"], "rm", "delete"),
    (&["runs"], "ls", "list"),
    (&["access", "member"], "rm", "remove"),
    (&["access", "project"], "rm", "remove"),
    (&["access", "dataset"], "rm", "remove"),
    (&["access", "table"], "rm", "remove"),
    (&["access", "function"], "rm", "remove"),
];

/// Writes each short form out in full. `args[0]` is the program name.
pub(crate) fn expand_aliases(args: &mut Vec<String>) {
    for (before, short, full) in ALIASES {
        let at = before.len() + 1;
        if args.get(at).is_some_and(|word| word == short)
            && args[1..at].iter().zip(*before).all(|(a, b)| a == b)
        {
            args[at] = (*full).to_owned();
        }
    }
    // `tables list` is `tables`.
    if args.get(1).is_some_and(|word| word == "tables")
        && args
            .get(2)
            .is_some_and(|word| word == "list" || word == "ls")
    {
        args.remove(2);
    }
}

/// Whether the command deletes something that cannot be brought back (D5). `words` follow the
/// program name.
pub(crate) fn destructive(words: &[&str]) -> bool {
    let mut words = words.to_vec();
    if let Some(at) = words.iter().position(|word| *word == "--org") {
        words.drain(at..(at + 2).min(words.len()));
    }
    words.retain(|word| *word != "--global");
    matches!(
        words.as_slice(),
        ["tables", "purge", ..]
            | ["project", "delete", ..]
            | ["token", "revoke" | "remove", ..]
            | ["deploy-key" | "access-token", "revoke", ..]
            | ["sources", "delete", ..]
            | ["sources", "destinations", "delete", ..]
            | ["group", "remove", ..]
    )
}

/// The specs that the longest run of leading words names; empty when none does.
fn matching(words: &[&str]) -> Vec<&'static Spec> {
    for length in (1..=words.len()).rev() {
        let found: Vec<&Spec> = COMMANDS
            .iter()
            .filter(|spec| spec.path.starts_with(&words[..length]))
            .collect();
        if !found.is_empty() {
            return found;
        }
    }
    Vec::new()
}

/// Where the command of `words` runs; `None` for an unknown one.
pub(crate) fn runs(words: &[&str]) -> Option<Runs> {
    matching(words).first().map(|spec| spec.runs)
}

/// The text of `stair help [<command>]`.
pub(crate) fn help(words: &[&str]) -> String {
    let found = matching(words);
    if found.is_empty() {
        return overview();
    }
    let blocks: String = found
        .iter()
        .map(|spec| {
            let node = match spec.runs {
                Runs::Native => "",
                Runs::App => "\n  Runs your app's code: needs Node and stairlabs in the project.",
            };
            format!("stair {}\n  {}{node}\n", spec.usage, spec.summary)
        })
        .collect();
    if found.iter().all(|spec| spec.runs == Runs::App) {
        return blocks;
    }
    format!("{blocks}\n{GLOBAL}")
}

const GLOBAL: &str = "\
On every command that runs in this binary:
  --json                 one JSON value on stdout; a failure is JSON on stderr
  --project <name|id>    another project for this command
  --profile <name>       another saved sign-in (or STAIR_PROFILE)
  -y, --yes              answer yes; needed for destructive commands without a terminal
";

fn overview() -> String {
    let list = |runs: Runs| -> String {
        COMMANDS
            .iter()
            .filter(|spec| spec.runs == runs)
            .map(|spec| {
                let name = spec.path.join(" ");
                format!("  {name:<18}{}\n", spec.summary)
            })
            .collect()
    };
    format!(
        "\
stair: work with your Stair projects from the terminal.

Start here:
  stair login                  sign in and pick a project
  stair link <project>         set this folder's project
  stair project list           your projects
  stair tables                 the project's tables

App commands (need Node and stairlabs in the project):
{app}
Commands:
{native}
`stair help <command>` shows its flags; `stair help --json` lists them all.

An organization is your team in the console. It holds projects, and every command works on
one project. The API calls a project an org, so --org and STAIR_ORG still work.
The project is, in order: --project, STAIR_PROJECT, STAIR_ORG, this folder's link
(.stair/org), then the sign-in's default.

{GLOBAL}
Environment:
  STAIR_URL      Table API base URL
  STAIR_TOKEN    bearer token
  STAIR_PROJECT  project id to use when none is given
  STAIR_BY       recorded on writes (default: stair-cli)
  Token source: $STAIR_TOKEN, $STAIR_TOKEN_COMMAND, the profile's token_command, its token

Kinds for `config add`: {kinds}

Exit codes: 0 success, 1 the server, a plan or a person refused, 2 usage or env error.
",
        app = list(Runs::App),
        native = list(Runs::Native),
        kinds = Kind::ALL.map(Kind::word).join(", ")
    )
}

/// `help --json`: every command with its flags.
pub(crate) fn help_json() -> Value {
    let commands: Vec<Value> = COMMANDS
        .iter()
        .map(|spec| {
            let mut flags: Vec<&str> = spec
                .usage
                .split([' ', '[', ']', '|', '.'])
                .filter(|word| word.starts_with('-') && word.len() > 1 && spec.path[0] != *word)
                .collect();
            flags.sort_unstable();
            flags.dedup();
            json!({
                "command": spec.path.join(" "),
                "usage": format!("stair {}", spec.usage),
                "summary": spec.summary,
                "runs": if spec.runs == Runs::App { "app" } else { "native" },
                "flags": flags,
            })
        })
        .collect();
    json!({
        "commands": commands,
        "global_flags": ["--json", "--project", "--profile", "--yes", "-y"],
    })
}
