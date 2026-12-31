# CLI

The `stair` command-line client signs you in, shows your project's tables, runs read-only SQL and
changes the project document with a plan first. Your code writes rows with the
[SDK](/guides/client) or the [API](/guides/rows).

The app commands `new`, `init`, `dev`, `test`, `plan`, `deploy` and `logs` run your project's
code, so `stair` runs them on Node, in the `stairlabs` installed in the project. Without it they
exit 1 and say to run `npm install stairlabs`. See [Declare and deploy](/guides/sdk-deploy).

Until the npm package ships this binary, `npx stair` inside an app is the SDK's own command and
has only the app commands. Outside an app, `npx stair` downloads an unrelated package.

On an open installation, `init` creates or takes the project named after the app, `<app>`, and
`dev` against a named server uses `<app>-dev`. One installation holds one of the two, not both, so
production and each developer need their own. The app name is the project id there, so the server
refuses `stair` and `stream`. `--organization` does nothing there. The local server that `dev`
starts without `STAIR_URL` is its own installation.

## Install

| From | How |
|---|---|
| Source | In a checkout of the repository: `cargo install --path bins/stair-cli --locked` |
| The console | **Connect**, then **CLI**, gives a one-line `curl` command that works for 10 minutes. Shown when the server's operator has turned downloads on |

A release can be older than these pages. `stair --version` says what you have.

## A first session

```sh
stair login --url https://stair.example.com   # sign in and pick a project
stair tables                                   # what is in it
stair head orders                              # first rows
stair query "select count(*) from orders"      # read-only SQL
stair link acme                                # this folder now means that project
stair config add table events --spec - < events.json  # edit it, offline
stair config diff                                     # what would change
stair config apply                                    # asks, then applies
```

To start from nothing on your own machine, follow the [open-source quickstart](/quickstart-open-source).

## Settings

| Variable | Meaning |
|---|---|
| `STAIR_URL` | Table API base URL. |
| `STAIR_TOKEN` | Bearer token. |
| `STAIR_TOKEN_COMMAND` | A command that prints a fresh token. |
| `STAIR_PROJECT` | Project id to use when none is given. `STAIR_ORG` is its older name. |
| `STAIR_BY` | Recorded as who made a change. Default `stair-cli`. |
| `STAIR_PROFILE` | Profile to use (same as `--profile`). |
| `STAIR_CONFIG_DIR` | Where profiles live. Default `~/.config/stair`. |

The token comes from, in order: `STAIR_TOKEN`, `STAIR_TOKEN_COMMAND`, the profile's
token command, the profile's token.

## Files

| Path | Holds |
|---|---|
| `./.stair/<org>.json` | The working copy of the org document. |
| `./.stair/<org>.json.revision` | The revision it was pulled at. |
| `./.stair/org` | This folder's project, set by `stair link`. |
| `~/.config/stair/profiles.toml` | Saved sign-ins (mode 0600). |

## Projects

An organization is your team in the console. It holds projects, and every command works on
one project. The API calls a project an org, so `--org <id>` and `STAIR_ORG` still work.

```sh
stair login             # sign in (a browser the first time), then pick a project
stair login analytics   # switch project by name; no browser while the sign-in works
stair project list          # your projects, * on the current one
stair tables --project "My Orders"
```

`--project <name|id>` picks another project for one command. When two projects share a
name, the CLI shows both ids and picks neither. `stair project list` lists the projects of the
organization you signed in to, and those you created. For another organization, run
`stair logout`, then `stair login`.

An open-edition installation serves [one project](/concepts#one-project-per-installation). There,
`link <other>` and `--project <other>` exit 1 with `instance_bound` and name the served project.
`project delete` of that project frees the installation.

## Database connection

```sh
stair db                   # the project's connection string, on standard output
stair db password --yes    # a new password; without --yes it asks
```

For an admin of the project or a superadmin. API keys are refused. See
[Connection string](/database/connect).

## Sign in

| Command | Does |
|---|---|
| `login [<project>] [--url u] [--token-stdin]` | Sign in if needed, choose the project and save the profile. In a terminal, a list to pick the project from with the arrow keys. |
| `login --token-command '<cmd>'` | Save a command that prints a fresh token. |
| `login --device-url <u> --token-url <u> --client-id <id>` | Sign in with a device code; refreshed on its own. |
| `logout [profile]` | Delete a profile. |
| `link [<project>]` | Set this folder's project and pull its document, keeping an existing working file. With no project, at a terminal, pick from a list that starts on `stair.json`'s `org`. |
| `project list` | Your projects, by name and id. |
| `project use [<project>]` | Set or show the default project of the sign-in. It is saved only after the server answers for it. |
| `project delete <id>` | Destroy a project. |
| `--version`, `-V`, `version` | The CLI version. |
| `whoami [--org o]` | The principal and its role in the org. With no project: the principal, its organization and its projects. |
| `usage [--org o] [--from t] [--to t] [--granularity hour\|day\|month] [--unit u]` | The org's metered usage as JSON. Needs an org admin or the admin token. See [Usage](/guides/usage). |
| `access-token create <name> [--project <id>] [--expires <days>]` | Create an access token and print it alone; its id and expiry go to standard error. |
| `access-token list [--person <user id>]` | Your access tokens. A superadmin may name another person. |
| `access-token revoke <id>` | Revoke an access token. A superadmin may revoke any. |

An [access token](/guides/security#access-tokens) acts as you, for an agent or CI. It lasts
7 days unless `--expires` says otherwise, at most 90, and `--project` limits it to one org.
The three `access-token` commands need your own sign-in, not a token. Give the agent the
token through `stair login --token-stdin` or `STAIR_TOKEN`.

A command takes its project from the first of: `--project`, `STAIR_PROJECT`, `STAIR_ORG`, the
folder's link (`.stair/org`), the sign-in's default and, on an open installation, the project it
serves (`GET /v1/instance`). A token limited to one project, a deploy key and a project service
token cannot read that last one, so name the project for them. A command that changes something on
the server prints `project: <name>` to standard error first.

`--profile <name>` (or `STAIR_PROFILE`) keeps a second sign-in, such as one for a local server.

## Help, scripts and agents

| Command or flag | Does |
|---|---|
| `help [<command>]`, `-h`, `--help` | All commands, or one command's flags. Changes nothing. |
| `help --json` | Every command with its flags, as JSON. |
| `--json` | One JSON value on standard output. A failure is `{"error":{"code","message"}}`, the last line of standard error. Not yet on app commands or `sql`. |
| `-y`, `--yes` | Answer yes. |
| `ls`, `rm` | Short for `list`, and for `remove` or `delete`. |

Nothing is asked without a terminal: the command exits 2 and names the flag that answers.

A command that deletes something for good asks first at a terminal, and needs `--yes` without
one: `tables purge`, `project delete`, `token revoke`, `token remove`, `deploy-key revoke`,
`access-token revoke`, `sources delete`, `sources destinations delete` and `group remove`.

`stair deploy --as-admin` can use your sign-in: `stair` sets `STAIR_URL` and
`STAIR_ADMIN_TOKEN` for it, unless they are already set. A saved token is passed only when the
URL is the one you signed in to. No other app command is given anything from your sign-in.

Old names were removed. Each one fails and names the new one: `pull`, `add`, `remove`, `ls` and
`apply` are under `config`; `plan` is `config diff`; `use` and `projects` are under `project`;
`switch` is `link`; `destroy` is `project delete`; `retire` and `purge` are under `tables`;
`view` is `head`; `mint` is `create`.

## Access and API keys

`access` needs the [enterprise edition](/enterprise/).

| Command | Does |
|---|---|
| `access member set <principal> admin\|member [--group readers\|writers]` | Add or change a person, or change the group of an existing key (`service:<name>`). |
| `access table\|function set <name> <principal> reader\|writer` | Grant on one table or function. |
| `access project set <principal> reader\|writer\|creator` | Grant on the whole project. |
| `access dataset set <dataset> <principal> reader\|writer\|creator` | Grant on a dataset. |
| `access member remove <principal>`, `access project remove <principal>` | Remove a member, or a grant on the project. |
| `access dataset remove <dataset> <principal>`, `access table\|function remove <name> <principal>` | Remove a grant. |
| `group create\|remove <group>` | Make or delete a group. |
| `group add-member\|remove-member <group> <principal>` | Change who is in it. |
| `group list [<group>]` | The groups, or one group's members. |

Service tokens. In the enterprise edition each one is a secret of an
[API key](/guides/agent-apps):

| Command | Does |
|---|---|
| `token create <name> --role admin\|writer\|reader [--org o]` | Make an org service token; prints it alone. In the enterprise edition it creates the key `service:<name>`, and the example grant goes to standard error. The enterprise edition ignores the role. |
| `token create <name> --role <role> --read <table>...` | The same, then grant `reader` on each table named. If a grant fails, the key exists and the command prints the line to run again. |
| `token create <name> --global` | Mint a global service token. |
| `token list [--org o \| --global]` | The service tokens' ids and names. For an org, admin only. |
| `token revoke <id> [--org o \| --global]` | Revoke a secret. The key stays. |

These need the enterprise edition:

| Command | Does |
|---|---|
| `token add <name> [--org o]` | Add a secret to a key and print it alone. The owner of an owned key, or an admin for a project key. |
| `token secrets <name> [--org o]` | The key's secret ids. Owner or admin. |
| `token keys [--org o]` | The project's keys: id, name and owner. One page. |
| `token access <name> [--org o]` | The key's grants. Owner or admin. One page. |
| `token remove <name> [--org o]` | Remove the key, its grants and its secrets. Owner or admin. |
| `settings [--org o]` | The key limit and the hosted MCP switch. Admin only. |
| `settings key-limit <n> [--org o]` | How many keys each member may own. Default 10. Admin only. |

See [Apps and agents that read tables](/guides/agent-apps).

## Deploy keys

| Command | Does |
|---|---|
| `deploy-key create <name> [--org o]` | Mint a [deploy key](/guides/security#deploy-keys) for `stair deploy`; prints it alone. |
| `deploy-key list [--org o]`, `deploy-key revoke <id> [--org o]` | List or revoke them. |

## Edit offline

These change only the working file and contact no server.

| Command | Does |
|---|---|
| `config add <kind> <name> [flags]` | Add an entry. |
| `config remove <kind> <name>` | Remove an entry. |

Kinds: `source`, `sink`, `function`, `stream-workflow`, `schedule`, `materialized-view`,
`pipeline`, `table`.

`config add` flags:

| Flag | Meaning |
|---|---|
| `--spec <object>` or `--spec -` | The entry as JSON, or read from standard input. |
| `--set path=value` | Set one field, repeatable. |
| `--replace` | Overwrite an entry of that name instead of refusing. Running the same `config add --replace` again gives the same file. |
| `--returns <json>`, `--params <json>`, `--volatility <text>` | Function fields. A function also takes its SQL body as the third argument. |

```sh
stair config add function total_for "select sum(total) from orders where customer = who" \
  --params '[{"name": "who", "type": "text"}]' --returns '"double precision"' \
  --volatility stable
```

## Diff and apply

To create a project from the command line, name it and apply its first document. This needs
superadmin rights. An open installation takes one project: the same steps for a second one answer
`instance_bound`.

```sh
export STAIR_PROJECT=acme
stair config add table orders --spec - < orders.json
stair config apply --new
```

| Command | Does |
|---|---|
| `config pull [org] [--force]` | Fetch the stored document; keeps local edits unless `--force`. |
| `config list [kind]` | Live state of the project's objects. |
| `config diff [org] [--new]` | Show what the working file would change. Sends nothing. |
| `config apply [org] [--new] [--yes]` | Diff, ask, then apply. Without a terminal it needs `--yes`, else it sends nothing and exits 2. `--new` only for a project with no stored document; with a pulled one it fails before any request and names `config apply`. |
| `tables retire <org> <label> <table_id>` | Retire a table. |
| `tables purge <org> <label> <table_id>` | Delete a retired table's data. |

`config apply` sends its document with an `Idempotency-Key`. When it gets no reply, or a 502, 503 or 504 that stair did not write, it sends the same document with the same key again, 1 s apart. The server runs that deploy once. A reply is awaited for twice `STAIR_APPLY_TIMEOUT_SECS` (default 60) plus 90 s, over all sends together. Set the variable to the server's value. No other command that changes something is sent again.

A request the server has not answered prints `waiting on PUT /v1/orgs/<org_id>/config... 30s elapsed` to stderr every 30 seconds. Standard output stays the final JSON. A server `internal` error adds a line pointing at the controller log and the org used.

## Scheduled functions and pipelines

| Command | Does |
|---|---|
| `schedules` | The org's schedules and pipelines, with their next and last run. |
| `runs list [--kind function\|pipeline] [--status s] [--function f] [--pipeline p] [--view v] [--schedule s] [--since t] [--until t] [--limit n] [--offset n]` | Runs, newest first. One page of up to 100 unless `--limit` says otherwise; read on with `--offset`. |
| `runs get <id> [--output text\|json]` | One run: its state, and each view of a pipeline with its tries and rows, and the refresh of each [synced table](/guides/synced-tables) it fills. |
| `runs cancel <id>` | Cancel a pending run. |

Each takes `--org o`. These need org admin or `writer` on the org. See
[Schedules and pipelines](/guides/pipelines).

## Sources <span class="ee">Enterprise</span>

[Connector sources](/enterprise/connectors): `sources list`, `connectors`, `get <name>`,
`create <name> --spec <object>`, `update <name> --spec <object>`, `delete <name>`, `run <name>`,
`pause <name>`, `resume <name>`, `preview --spec <object>`, and for org admins
`sources destinations list` and `delete <id>`.

## Types

`gen types --lang ts|py --out <dir> [--check]` writes [typed definitions](/guides/client#generate-types)
of the project's tables and functions.

## Query

| Command | Does |
|---|---|
| `query "<sql>"` or `query -f <file\|->` | Run read-only SQL. A table on a terminal, CSV when piped. `--output table\|csv\|json\|ndjson`, `--limit n`, `-x` for expanded display. |
| `sql` | Interactive shell with `\dt`, `\d <table>`, `\x`, `\timing`, `\format <f>`, `\q`, history and completion. |
| `head <table> [-n rows]` | First rows of a table (default 10). |
| `describe <table\|function>` | Columns and types of a table, or arguments of a function. |
| `tables` | The org's tables. A member or an API key sees the tables it may read. |

Each takes `--org o`.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | Success. |
| `1` | The server, a plan, or you refused. |
| `2` | Usage or environment error. |
