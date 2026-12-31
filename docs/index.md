---
title: Documentation
aside: false
pageClass: docs-home
---

<div class="home-hero">
<div class="home-intro">
<img class="home-mark" src="/mark.svg" alt="">
<div>

# Stair Docs

Learn how to build with Stair through quickstarts, guides and API reference.

</div>
</div>
<div class="home-prompt">

::: code-group

```text [Agent prompt]
Help me set up Stair in this app. Do the following:

1. Run `npm install stairlabs`.
2. Read STAIR_URL, STAIR_ORG and STAIR_TOKEN from .env.
   Never print or commit them.
3. Keep every Stair call on the server.
4. Show me the change before you touch any table.
```

```sh [CLI]
# Install it from your console: Connect, then CLI
stair login      # asks for the address, then signs you in
stair tables     # what is in your project
stair query "select count(*) from orders"
```

:::

</div>
</div>

<div class="home-row">
<div class="home-side">

## Start building

New to Stair? [Try it on your machine](/quickstart-open-source): a working app, with no account.

</div>
<div class="home-tiles">

- <span class="tile-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M7 18a4 4 0 0 1-.6-7.96A6 6 0 0 1 18 9.5 4.3 4.3 0 0 1 17.5 18z"/></svg></span> [Cloud](/quickstart)
- <span class="tile-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><rect x="4" y="4" width="16" height="7" rx="1.5"/><rect x="4" y="13" width="16" height="7" rx="1.5"/><path d="M8 7.5h.01M8 16.5h.01"/></svg></span> [Open source](/quickstart-open-source)
- <span class="tile-icon"><span class="mono">N</span></span> [Next.js](/guides/nextjs)
- <span class="tile-icon"><span class="mono">TS</span></span> [TypeScript](/guides/sdk-deploy)
- <span class="tile-icon"><span class="mono">Py</span></span> [Python](/guides/client)
- <span class="tile-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M3 12h18M12 3c2.5 2.5 3.8 5.5 3.8 9S14.500 18.500 12 21c-2.500-2.500-3.800-5.500-3.800-9S9.500 5.500 12 3z"/></svg></span> [HTTP API](/reference/api)
- <span class="tile-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M7 9l3 3-3 3M13 15h4"/></svg></span> [CLI](/local-development/cli-getting-started)
- <span class="tile-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M9 3v5M15 3v5M6 8h12v3a6 6 0 0 1-12 0zM12 17v4"/></svg></span> [MCP](/guides/mcp)
- <span class="tile-icon"><span class="mono">AI</span></span> [AI tools](/guides/ai-tools)

</div>
</div>

<div class="home-row">
<div class="home-side">

## Build your backend

Tables, logic and files behind one API, from the first row to large queries.

</div>
<div class="home-cards">

- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><ellipse cx="12" cy="5.500" rx="8" ry="3"/><path d="M4 5.500v13c0 1.700 3.600 3 8 3s8-1.300 8-3v-13M4 12c0 1.700 3.600 3 8 3s8-1.300 8-3"/></svg></span> **[Database](/database/tables)** Declare tables and get an API over Postgres.
- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M8 4c-2 0-3 1-3 3v2c0 2-1 3-2 3 1 0 2 1 2 3v2c0 2 1 3 3 3M16 4c2 0 3 1 3 3v2c0 2 1 3 2 3-1 0-2 1-2 3v2c0 2-1 3-3 3"/></svg></span> **[Functions](/guides/functions)** Named actions written in SQL, run as one transaction.
- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M3 7a2 2 0 0 1 2-2h4l2 2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z"/></svg></span> **[Files](/guides/files)** Uploads in your own S3, through short-lived links.
- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M5 20v-8M12 20V5M19 20v-11M3 20h18"/></svg></span> **[Analytical tables](/guides/lake)** Events, logs and history as Iceberg tables.
- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg></span> **[Schedules and pipelines](/guides/pipelines)** Run work on a clock or when data changes.
- <span class="card-icon"><svg class="ico" viewBox="0 0 24 24" aria-hidden="true"><path d="M9 3v5M15 3v5M6 8h12v3a6 6 0 0 1-12 0zM12 17v4"/></svg></span> **[AI agents](/guides/mcp)** Give an agent tools, and only the access it needs.

</div>
</div>

<div class="home-row">
<div class="home-side">

## Extend your database

Keep results ready, copy data out and react to changes.

</div>
<div class="home-links">

- [Views](/database/views)
- [Synced tables](/guides/synced-tables)
- [Replication](/database/replication)
- [Partitions](/database/partitions)
- [Webhooks](/database/webhooks)
- [Connector sources](/enterprise/connectors)

</div>
</div>

<div class="home-row">
<div class="home-side">

## Explore more

Learn how the pieces fit and how to run them safely.

</div>
<div class="home-cards">

- **[The Stair way to build](/guides/the-stair-way)** Add one piece at a time.
- **[Local development](/local-development/)** Build on your machine with the CLI.
- **[Access control](/guides/access-control)** Who can do what in a project.
- **[Architecture](/architecture)** The parts and how they talk.
- **[Core concepts](/concepts)** Projects, tables, functions and keys.
- **[What works today](/status)** What is built, and how to get it.

</div>
</div>

<div class="home-row">
<div class="home-side">

## Self-host Stair

Run it on your own servers, under Apache-2.0.

</div>
<div class="home-cards">

- **[Docker](/self-hosting/docker)** One Compose file for Postgres and Stair.
- **[Keys](/self-hosting/keys)** The server's own keys and how to keep them.
- **[S3 storage](/self-hosting/s3)** For analytical tables and files.
- **[Postgres](/guides/postgres)** What your database needs.

</div>
</div>
