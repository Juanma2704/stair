# What works today

Stair is at `0.2.0-rc.1`. This page says what is built in the code.

## Built

- Operational tables, the rows API and read-only SQL statements.
- Analytical tables on Iceberg. Off until you turn them on.
- Copying your operational tables into analytical tables (change capture).
- Functions, and starting a function later.
- Schedules, materialized views, pipelines and synced tables.
- Files.
- The `stair` CLI, and the local MCP server.
- The TypeScript SDK with `stair new`, `stair dev` and `stair deploy`.
- The [Next.js starter](/guides/nextjs).
- The Python client.
- The execution log.

## Preview

- [Neon](/postgres/neon) and [Supabase](/postgres/supabase) as the Postgres server.

## Before you install

| Part | How you get it |
|---|---|
| Local server | `stair dev` and `stair test` need no Docker on Linux and macOS |
| Server image | [From Docker Hub](/guides/docker): `juanmartinvarela/stair-server`. Needed for Windows and the Compose server |
| TypeScript SDK | From npm: `npm install stairlabs` |
| Python client | Build it from the repository |
| CLI | Build from source |

::: danger Coming from a build with batch workflows
Those installs must be reset, which deletes all data. See
[Coming from batch workflows](/guides/pipelines#coming-from-batch-workflows).
:::
