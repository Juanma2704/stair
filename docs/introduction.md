# What is Stair

Stair is an open-source backend for apps and AI agents, with analytics built in. Your app reads and writes in Postgres, large queries run on analytical tables in
your own S3, and everyone reaches both through one API.

## The idea

Most apps start with one database. Then they add an API layer, a job runner, a warehouse for
analytics and a copy job to fill it. Then an AI agent needs access to all of it, often with the
database password.

Stair replaces that pile with one backend:

1. **Declare.** You say which tables and functions you want, in TypeScript or JSON.
2. **Ship.** Stair shows you the plan, then creates them.
3. **Manage.** Change them from the CLI, the API, an agent or the enterprise console. The same plan applies.
4. **Analyze.** Join app data with events and history in SQL, without loading your app's database.
5. **Govern.** Apps and agents never hold a database password. They hold a token for the API.

## The parts you use

| Part | What it is for |
|---|---|
| [Operational tables](/guides/rows) | Your app's data, in Postgres. |
| [Analytical tables](/guides/lake) | Events, logs, traces and history, as Iceberg tables in S3. |
| [Functions](/guides/functions) | Actions such as `close_ticket`, written once in SQL. |
| [Schedules and pipelines](/guides/pipelines) | Work that runs on a clock or after data changes. |
| [Synced tables](/guides/synced-tables) | A pipeline's results, editable by your app. |
| [Files](/guides/files) | Uploads stored in your S3. |
| [MCP server](/guides/mcp) | The door for AI agents. |

## Two editions

The **open edition** is the backend itself: tables, the API, functions, pipelines, files, the SDKs,
the CLI and the MCP server. Each token has one role for the whole project: reader, writer or admin.
One installation serves [one project](/concepts#one-project-per-installation); a second project needs
a second installation. The source is Apache-2.0, so a fork may remove that limit.

The [**enterprise edition**](/enterprise/) adds rights per table and function, members and groups,
API keys with owners, hosted MCP, connectors and copies of tables to other databases. As stair Enterprise, it also serves many
projects on one installation.

## Next

- [Try Stair on your machine](/quickstart-open-source), or use the [Cloud quickstart](/quickstart).
- [Learn the core concepts](/concepts).
- [Follow the Stair way to build](/guides/the-stair-way).
- [Check what works today](/status).
