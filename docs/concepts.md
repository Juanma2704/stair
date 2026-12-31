# Core concepts

Six words cover most of Stair.

## Project

A project is one tenant. Each project has its own Postgres database, its own database roles and its
own list of tables and functions.

The API and many settings call a project an **org**: every path starts with `/v1/orgs/{org}`. The
CLI accepts both `--project` and `--org`.

## One project per installation

An open-edition installation serves **one project**. The first project document applied on it
creates that project and binds the installation to it. A plan or apply for any other project is
refused with `instance_bound`, data routes for any other project answer `404`, and there is no
project create route. `GET /v1/instance` says which project the installation serves.

- **Another project** needs another installation: its own controller and Table API, with their own
  catalog database, S3 prefix and Postgres server. With Docker Compose, see
  `deploy/quickstart/README.md` in the repository.
  Production and each developer's server project are separate installations.
- **Deleting or destroying** the served project frees the installation. A deleted project keeps its
  data until it is destroyed, and its id is never used again. If a first apply stopped part way,
  destroy the project: deleting it does not free the installation.
- **The source is Apache-2.0**, so a fork may remove the limit. Running many projects on one
  installation is what stair Enterprise, the [enterprise edition](/enterprise/), is for.

The limit comes with the server you run, not with `STAIR_DEPLOYMENT`.

### Run the processes apart

The Table API asks the controller which project the installation serves, at start, every 30 seconds
and after each project document call. If it gets no answer for more than **60 seconds**, the data
routes answer `503 unavailable` until the controller answers again. A controller restart or failover
longer than that takes your app's reads and writes down.

### Upgrade an installation with several projects

A catalog that already holds more than one project starts **over limit**. Data, function and file
routes answer `503 instance_over_limit` for every project, and the controller refuses plans, applies
and other project document changes, except deleting or destroying a project. Delete or destroy all
but one, or run the enterprise server on the same catalog. Over limit does not stop the engine:
scheduled work goes on, sinks go on under the enterprise server, and connection strings keep working.

## Project document

The project document says what the project should have: tables, functions, schedules, views,
pipelines and, in the [enterprise edition](/enterprise/), copies to other databases. You can write it as JSON or generate it from TypeScript.

You change it in two moves:

1. **Plan.** Stair lists what would change. Nothing changes yet.
2. **Apply.** Stair makes the changes.

Each stored document has a revision, so two people cannot overwrite each other without noticing.

[Define your tables](/guides/org-documents) shows the format.

## Tables

| Kind | Where rows live | Good for | Writes |
|---|---|---|---|
| **Operational** | Postgres | What your app reads and changes all day | Insert, upsert, update, delete |
| **Analytical** (`lake`) | Apache Iceberg in S3 | Events, logs, traces, history | Append or upsert, a short delay before reads |
| **Synced** | Postgres, filled by a pipeline | Results your app then edits | As operational |

## Functions

A function is a named SQL action with typed arguments, such as `open_orders_for(who)`. It runs as one
transaction with the caller's rights. See [Functions](/guides/functions).

## The Table API

The Table API is the one HTTP door to your data. The SDKs, the CLI, the console and the MCP server
all call it. No client ever receives a database password.

## Tokens and roles

Every request carries a token. In the open edition a token has one role in its project:

| Role | Can |
|---|---|
| `reader` | Read rows, run `SELECT` statements and call read-only functions |
| `writer` | Also insert, update, delete and call functions that write |
| `admin` | Also change the project document and manage tokens |

A **superadmin** is someone listed in the server's settings. Superadmins create and delete projects.
The open edition holds [one project at a time](#one-project-per-installation).

The [enterprise edition](/enterprise/) replaces whole-project roles with
[grants](/guides/access-control) on single datasets, tables and functions.

## Next

- [Quickstart: Cloud](/quickstart) or [open source](/quickstart-open-source)
- [Sign-in and tokens](/guides/security)
