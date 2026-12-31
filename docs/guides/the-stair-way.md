# The Stair way to build

Stair is a set of pieces you add as your app needs them. Start with a table. Add the rest one at a
time, and keep the rules next to the data.

## The steps at a glance

1. [Start with a table](#start-with-a-table-postgres-and-an-api)
2. [Know who is calling](#know-who-is-calling)
3. [Give each person their own rows](#give-each-person-their-own-rows)
4. [Handle files](#handle-files)
5. [Put rules in functions](#put-rules-in-functions)
6. [Run work on its own](#run-work-on-its-own)
7. [Analyze without slowing your app](#analyze-without-slowing-your-app)
8. [Let agents in](#let-agents-in)
9. [Get ready for real traffic](#get-ready-for-real-traffic)

## Start with a table: Postgres and an API

Declare a table and you have an API for it. There is no server to write for reading, filtering,
inserting or updating rows. Spend the time on the table's columns, its key and its indexes.

Build it: [Tables](/database/tables), [Rows API](/guides/rows), [Quickstart](/quickstart).

## Know who is calling

Your app signs people in, with the sign-in you already use. Stair checks which app, person or agent
is calling it, by token.

::: warning Tokens stay on your server
A token can do everything its role allows. Never put one in a browser or a mobile app.
:::

Build it: [API keys and tokens](/guides/api-keys), [Next.js quickstart](/guides/nextjs).

## Give each person their own rows

Write a function that takes the person as an argument, and have your server pass the signed-in one.
Keep every read and write in one file, so it is easy to check.

```ts
export const notesOf = query({
  args: { who: c.text() },
  body: ({ who }) => notes.where({ owner: who }),
});
```

Build it: [Database functions](/guides/functions), [Access control](/guides/access-control).

## Handle files

Store uploads in your own S3. Stair hands each client a short-lived link, and keeps the list of
files.

Build it: [Files](/guides/files), [S3 storage](/self-hosting/s3).

## Put rules in functions

"Only an open ticket can be closed" belongs in a function. It runs as one transaction, and every
caller goes through the same rule.

Build it: [Database functions](/guides/functions).

## Run work on its own

Use a schedule for the clock, `run_later` for one delayed job, and a pipeline to keep a summary
fresh when data changes. Your app does not need to ask again and again.

Build it: [Schedules and pipelines](/guides/pipelines), [Views](/database/views).

## Analyze without slowing your app

Send events and history to analytical tables, and copy your app's tables there too. Query them with
SQL, away from the database your app depends on.

Build it: [Analytical tables](/guides/lake), [Replication](/database/replication).

## Let agents in

Give an agent its own token with only what it needs. Start read-only.

Build it: [Build with AI tools](/guides/ai-tools), [MCP](/guides/mcp).

## Get ready for real traffic

Before you open it to people:

- Sign-in is on, and the first admin token is rotated.
- Each app and agent has its own token.
- TLS and rate limits sit in front of the Table API.
- Postgres and `credential-key` are backed up, and you have tried a restore.
- You know where to look when something fails.

Build it: [Self-hosting](/self-hosting/), [Self-hosted keys](/self-hosting/keys),
[Execution log](/guides/logs).

## Where to go next

- [Quickstart: Cloud](/quickstart) or [open source](/quickstart-open-source)
- [Command line](/local-development/cli-getting-started)
- [Architecture](/architecture)
