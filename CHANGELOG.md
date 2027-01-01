# Changelog

Versions follow [SemVer](https://semver.org). While the major version is 0, a minor release may break.
Each release has a `## [X.Y.Z]` heading; the release workflow copies that section into the release notes.

## [Unreleased]

## [0.2.1]

- `stair dev` and `stair init` work on a single-org server for an app with a hyphen in its name, such
  as `my-app`: the org is `my_app`. In 0.2.0 the server refused the name.

## [0.2.0]

- The TypeScript SDK accepts the weak `ETag` that a compressing proxy, such as Cloudflare, puts on
  the configuration revision.

- **Breaking:** the web console is part of Stair enterprise. The open edition no longer ships it,
  and the quickstart has no `console` profile. Use the CLI, the SDKs, the API or MCP.
- **Breaking:** sinks (copies of tables to PostgreSQL, TimescaleDB, Supabase and webhooks) are an
  enterprise feature. The open edition refuses every `sinks` entry at plan, apply and deploy. A
  project that already has sinks stops running them, and no deploy of it succeeds until a project
  admin removes them (`stair config pull`, `stair config remove sink <name>`, `stair config apply`;
  a deploy key cannot change `sinks`). Saved sink progress and destination tables are kept, and
  queries and writes keep working. `stair-enterprise-server` on the same data runs the sinks again.
- A sink that was stopped for more than about five days, for example while a project ran on the open
  edition, may find its changes gone from the log. A database sink then empties its destination table
  and copies it again. A `webhook` sink stops, and the missed changes are not sent; rename the entry
  to start from the present.
- With no project, `stair login` and `stair whoami` say who you are and which organization the
  sign-in has (new route `GET /v1/whoami`; the server needs this release too).
- `stair describe` also shows a function's arguments.
- A project-limited access token asked about another project now gets "no access", not "table not
  found". The message says a project goes by its id.
- Analytical tables need a Docker Compose server. `stair dev --lake`, listed under 0.1.2, does not
  run them: `stair dev` refuses a Lake table or a materialized view on its local server.
- A server starts from one command, with no clone and no `.env`:
  `docker compose -f oci://docker.io/juanmartinvarela/stair-compose:<version> up -d --wait`. The same
  `compose.yaml` is attached to the GitHub release.
- **Breaking:** an open-edition installation serves one org (project). The first org applied binds
  it; a plan or apply for another answers `instance_bound`, the other routes of another org answer
  404, and `POST /v1/orgs` and `GET /v1/orgs?organization=` answer 404.
  `STAIR_PROJECTS_PER_CREATOR` and `STAIR_PROJECT_CEILING` are ignored there. Run another
  installation for another project, or stair Enterprise for many on one. Deleting or destroying the
  served project frees the installation.
- **Breaking:** an open installation whose catalog already holds several orgs starts over limit:
  data, function and file routes answer 503 `instance_over_limit`, and plans, applies and other
  project changes are refused except delete and destroy. Delete or destroy all but one, or run
  `stair-enterprise-server` on the same catalog, before or after you upgrade. In a split deployment,
  a controller that does not answer for more than 60 s now takes the data routes down. Upgrade
  the controller first: a Table API that starts against an older one checks nothing until restarted.
- `GET /v1/instance` names the served org. The CLI uses it when no project is set, and the console's
  token mode shows that org only.
- `stair init` and `stair dev` work on an open installation: the org is `<app>` or `<app>-dev`, and
  one installation holds one of the two.
- Each project has a Postgres connection string: operational tables under their own names, and, with
  the Lake front, analytical tables to read and add to. Admins see it with `stair db` or on the
  project's page, and can change its password. It is off until the operator sets
  `STAIR_DATABASE_LOGIN_ADDRESS`. Experimental on Neon and Supabase: Neon's own `postgres` and `template1`,
  and Supabase's own `template1`, no longer block the string unless stair uses a database of that name;
  on Supabase, close `postgres`, and the string may use the shared pooler. See
  `docs/database/connect.md`.

## [0.1.2]

- `stair dev` and `stair test` run without Docker on Linux (x64 and arm64, glibc 2.35 or later) and
  macOS: `stair-server` and Postgres 17 are child processes, with their files in `.stair/`. An app
  already set up in Docker stays there. Windows, `--lake` and `STAIR_IMAGE` use Docker.
  `STAIR_SERVER_BIN` names another server binary.
- The `stairlabs-<os>-<cpu>` packages also hold `stair-server`, and `stairlabs` depends on the
  matching `@embedded-postgres` package. Both are optional dependencies, so a production
  `npm install` downloads them too.
- `stair dev --lake` runs analytical tables on the local server. It needs
  `STAIR_LAKEKEEPER_ACCEPT_TERMS=true`, which accepts Lakekeeper's terms of use.

## [0.1.1]

- Security: the server and CLI bundle SQLite 3.54.1 (RUSTSEC-2026-0459), and the XML and
  Markdown parsers with known denial-of-service flaws are updated.
- The TypeScript SDK calls declared functions as Convex does: `client.query(api.notes.notesOf,
  { who })` and `client.write(api.notes.removeNoteOf, args)`, with `api` from
  `stair/_generated/api.ts`, which `stair dev` and `stair deploy` write. `new Client()` sends
  nothing until the first use. In development a call waits for `stair dev` to apply it.
- **Breaking:** `Client.register` and `Client.call` are removed. Use `client.query` and
  `client.write`, or `client.function(name).call(args)` for a function known only by its server
  name. The `stairlabs/declare` types `Mutation` and `Mutations` are now `WriteStatement` and
  `WriteStatements`.
- Short forms take the client's filters, `order` and `limit`, and a table starts a read with
  `order` or `limit`. `fail(message, { unless })` also takes a short read, which has to find a row.
  `every` and `onChange` take one view with no `pipeline`.
- A function call is one request, in TypeScript and Python: the client no longer reads the
  function list, and every call carries an idempotency key. A name the server does not know now
  raises `NotFoundError` (`PGRST202`, 404), not `InvalidRequestError`.
- **Breaking (TypeScript types):** a table with known columns, from a declaration or from
  `stair gen types`, checks column names, in `select("id,total")` too, and filter values. `eq` no
  longer takes `null` (use `is`). On a declared table `insert` and `upsert`, and the short form
  `orders.insert` in a body, require the never-null columns.
- `query`, `write` and `materializedView` take `tables: [orders]`, which types `db`.
- **Breaking:** one `stair` command line (P19.8). `pull`, `add`, `remove`, `ls` and `apply` are
  under `config`; `plan` is `config diff`; `use` and `projects` are under `project`; `switch` is
  `link`; `destroy` is `project delete`; `retire` and `purge` are under `tables`; `mint` is `create`;
  `view`, `drop` and `switch org` are gone. `config add` and `sources` take `--spec`, not `--json`.
- **Breaking:** `token revoke`, `token remove`, `deploy-key revoke`, `access-token revoke`,
  `sources delete`, `sources destinations delete` and `group remove` need `--yes` without a terminal.
- `--json` on every command that runs in the binary, `help <command>`, `help --json`, and `stair`
  runs the app commands through the project's `stairlabs`.
- **Breaking:** `stair apply` without a terminal now needs `--yes`. Without it, it prints the plan,
  sends nothing and exits 1. Add `--yes` to scripts that apply.
- `npx stairlabs@next init` with no `STAIR_URL` adds stair to an app you have: `stair.json`,
  `stair/tables.ts`, the dependency and a `dev:stair` script. It replaces nothing.
- The TypeScript package's types resolve under `moduleResolution: node`.
- **Breaking:** `stairlabs` needs Node `^20.19.0 || >=22.12.0`.
- `stair dev` no longer hangs on Node 20.19 when its first health check gets no answer.

## [0.1.0-rc.7]

- `stair logs` prints function runs and failure codes in the terminal as they happen.

- Function calls and row requests spend less time in Postgres: a call reads the function's
  definition once, and database sessions keep their prepared statements. Behind your own pooler in
  transaction mode without protocol-level prepared statements (PgBouncer
  `max_prepared_statements=0`), set `STAIR_TABLE_API_STATEMENT_CACHE=off`.

## [0.1.0-rc.6]

The execution log gains three columns: `trace_id`, `caller_span_id` and `key_owner`. The drop
counter `stair_run_log_dropped_total` gains the label `buffer` (`executions` or `access`).

Upgrade in this order. A materializer on the old layout stops on a record that holds a new column,
and an Operational insert that names a missing column loses its whole batch.

1. Upgrade the controller.
2. Apply every project again with its stored document.
3. Upgrade the workers and the Table API.

A deployment that runs every role in one image cannot do this. Upgrade it, then apply every project
at once; entries of an Operational log written in between are lost. Do not roll the controller back
after step 2: an apply with the old layout drops the columns.

- A new open server no longer answers `500` when a project's first tokens are created. The
  statement that stored the admin token stayed on its database connection with a wrong type.
- The open server starts when its controller needs time for the database migrations. The worker
  now tries to register for a minute. A worker on its own with a wrong controller address takes
  that minute to say so.
- `stair dev` no longer misses a file that an editor replaced, and it waits until `stair/` is
  quiet before it applies. When the server gives no answer during a round, it tries again after a
  pause, without a save.
- `stair dev` needs only Docker. With no `STAIR_URL` it starts a stair server on your machine,
  makes the dev project there and removes the containers when it ends. The rows stay. The image
  has the SDK's version, so an SDK release needs the server image of the same version first.
- `stair dev --start "next dev"` also runs your app. It starts the command once every table and
  function is live, gives it the dev project's `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`, and
  one Ctrl-C ends both.
- `npx stairlabs@next new shop` writes a Next.js app to start from: people sign in and see only
  their own notes. It signs in with GitHub in production and with two sample people in development.

## [0.1.0-rc.5]

API keys replace agents (enterprise edition). This breaks agents:

- The `agent:` principal, agent tokens, managers, pause and resume, the agent routes, the
  `stair agent` commands and the console's Agents tab are gone. A token that starts with
  `stair-agent.` gets `401`. `STAIR_AGENT_TOKEN_KEY` is no longer used.
- A service token is a secret of an API key (`service:<name>`). Any member can create keys, from
  the console or with `stair token mint <name> --role <role> [--read <table>]`. A member's key
  never holds more than its owner and is removed with them; an admin's key belongs to the project.
- Creating a name that a key already holds answers `409 name_taken`. To rotate, add a second
  secret (`stair token add <name>`) and revoke the old one.
- A member owns at most 10 keys, and an owned key holds two secrets. `agent-limit` is now
  `stair settings key-limit <n>` and `PUT /v1/orgs/{org}/settings/key-limit`.
- New routes `GET /v1/orgs/{org}/api-keys`, `…/api-keys/{name}/access` and `GET` and `POST
  …/api-keys/{name}/secrets`. New commands `stair token add|secrets|keys|access|remove`.
- A key may call an action it holds the right on without rights on the tables the body touches.
  Existing keys that hold an action but not its tables start working.
- A key can create connector sources. An app's runtime principal must be a project key.

Upgrade, in this order. It is forward only: an older Table API refuses the new kernel (version 8).

1. R1: release The integration layer with API key callers. Agents still work.
2. R2: back up every org database.
3. R3: upgrade the controller. An apply or a project create now installs kernel 8, and that org
   answers `503` until R4.
4. R4: upgrade the Table API, console, CLI and SDK. Every org still at version 7 answers `503`.
   A controller, Table API and CLI in one image make R3 and R4 one step.
5. R5: apply each org's stored document again. Each org serves again. Agents, their grants and
   group memberships are deleted; a source an agent created pauses at its next run. Every
   existing `service:` member becomes a project key, and its old secrets keep working.
6. R6: remove `STAIR_AGENT_TOKEN_KEY`, and release the integration layer without the agent forms.

An older SDK's `stair init` still works for a new app name. An older CLI or console gets `409`
when it mints an existing name, and `404` on agent routes.

SDK packages:

- `stair init --organization <id>` and `createOrg`'s `organization` create the org in that
  organization.
- `stair dev` needs a server that lists the projects you created (`GET /v1/orgs?creator=me`).
  It applies only to an org in that list. Upgrade the server first.
- `stair dev --organization <id>` creates your developer org in that organization.
- Row types of a declared table are `T | null` for a column without `notNull()` that is not
  part of the key. This can fail a typecheck that passed before.
- `update` and `delete` resolve to the number of rows matched, or `null` from an older server.
- An `action` body may return an array of statements, run in one transaction.
- A function body may hold `;` inside a quoted string, as in `concat_ws('; ', a, b)`.
- `stair init` with an app name whose key exists fails with `name_taken`; pick another app name
  or remove the key.
- `stair deploy` builds `.mjs` files, so Node no longer warns `MODULE_TYPELESS_PACKAGE_JSON`.

Server:

- A new service token or deploy key works at once, not after up to 30 seconds.
- `PATCH` and `DELETE` on an Operational table answer `Content-Range: */N`.
- On the enterprise edition, `POST /v1/orgs` from a person without an `organization` answers
  `400`. The admin token and service tokens may still leave it out.

## [0.1.0-rc.4]

CLI (`stair`):

- `stair login [<project>]` signs in if needed, then picks a project by name. A sign-in that
  still works is reused.
- New `stair projects` and `stair --version`. `--project <name|id>` works on every command.
- The CLI says "project" where it said "org". `--org` and `STAIR_ORG` still work.
- `stair use` takes a name. With no argument it prints the project id, and the name on stderr.
- `ls orgs` heads its first column `PROJECT`.
- `access member set` for an agent or group now says which grant to use instead.

## [0.1.0-rc.4]

CLI (`stair`):

- `stair login [<project>]` signs in if needed, then picks a project by name. A sign-in that
  still works is reused.
- New `stair projects` and `stair --version`. `--project <name|id>` works on every command.
- The CLI says "project" where it said "org". `--org` and `STAIR_ORG` still work.
- `stair use` takes a name. With no argument it prints the project id, and the name on stderr.
- `ls orgs` heads its first column `PROJECT`.
- `access member set` for an agent or group now says which grant to use instead.

## [0.1.0-rc.3]

SDK packages (`stair-sdk` on npm and TestPyPI):

- `client.tables()` and `client.table(name).describe()`, in TypeScript and Python.
- The Wasm core ships inside the package's JavaScript, so Next.js and other bundlers need no
  setting for it.

CLI (`stair`):

- `--help` after any command only prints help.
- `use` refuses flags and `list`, and saves an org only after the server answers for it.
- `access` names a bad role or right and the values it takes.
- `tables` works for members and agents.
- New `token list`, `token revoke`, and `agent create --read <table>`.
- After minting, a note says a new token can take 30 seconds to work.

Server:

- A path no route serves says so, and a caller with no access to an org is named in the 404.
- On the kernel build, the reply to minting an org service token says which grant it needs.
- A bad member or right body names the fields and values the route takes.

## [0.1.0-rc.2]

`stair login` reads the API URL that `install.sh` saves, so a first login asks for none.

## [0.1.0-rc.1]

First public release.
