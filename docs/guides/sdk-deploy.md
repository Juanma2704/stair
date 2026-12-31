# Declare and deploy

Write your tables and functions in TypeScript, in a `stair/` folder next to your app.
`stair deploy` applies them when your app builds, and your server code imports the same
declarations, fully typed.

::: warning The code is the whole document
`stair deploy` and `stair dev` write every table, function, schedule, view and pipeline from your
code. Anything you added another way, such as with the Rust CLI, must be declared in the code before
your first deploy.
:::

## The pieces

| Piece | What it is |
|---|---|
| `stairlabs/declare` | Builders for tables, functions, schedules and pipelines |
| `stairlabs` | The client your server code calls |
| `npx stair` | `new`, `dev`, `test`, `init`, `deploy`, `plan` and `logs` |
| `stair.json` | The app's name, folder and production project. No secrets |

The `npx stair` command comes with the npm package. The [`stair` CLI](/reference/cli) is a different
program with the same name.

## Install

```sh
npm install stairlabs
```

Node 20.19 or later (on Node 22, 22.12 or later). To start a new app, `npx stairlabs new shop` writes the
[Next.js starter](/guides/nextjs), a small app where people see only their own notes.

To add stair to an app you already have, see
[the quickstart](/quickstart-open-source#add-stair-to-an-existing-app).

## A whole app in three files

```ts
// stair/tables.ts
import { c, table } from "stairlabs/declare";

export const notes = table("notes", {
  id: c.text().key(),
  owner: c.text().notNull().index(),
  body: c.text().notNull(),
  created_at: c.timestamptz().notNull(),
});
```

```ts
// stair/notes.ts
import { c, query, write } from "stairlabs/declare";
import { notes } from "./tables";

export const notesOf = query({
  args: { who: c.text() },
  body: ({ who }) => notes.where({ owner: who }),
});

export const removeNoteOf = write({
  args: { who: c.text(), note: c.text() },
  body: ({ who, note }) => notes.delete().where({ id: note, owner: who }),
});
```

`stair dev` and `stair deploy` write `stair/_generated/api.ts`. Commit it, and call your
functions from server code as a Convex app does:

```ts
import { Client } from "stairlabs";
import { api } from "@/stair/_generated/api";
import { notes } from "@/stair/tables";

const client = new Client();

const rows = await client.query(api.notes.notesOf, { who: userId });
await client.write(api.notes.removeNoteOf, { who: userId, note: id });
await client.table(notes).select("id,body").eq("owner", userId);
await client.statement("select count(*) from notes");
```

A `query` is called with `client.query` and a `write` with `client.write`; the wrong one is a type
error, as is a wrong argument, table, column or value type, or a missing required column. Each
function call is one request.

`new Client()` sends nothing until you use it and reads `STAIR_URL`, `STAIR_TOKEN` and
`STAIR_ORG` then, so `next build` needs none, and a wrong token shows at that first call. With
`NODE_ENV=development`, a call to a function that `stair dev` has not applied yet waits up to 10
seconds for it.

::: warning Stair does not know your users
It knows which key is calling. Your server code must pass the signed-in person as an argument, and be
the only code that uses the client.
:::

## Work locally

```sh
npx stair dev
```

With no `STAIR_URL`, this starts a Stair server on your machine, creates a `<app>-dev` project and
prints `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`. It applies your code again on each save. Ctrl-C
stops it; your rows stay.

The server is `stair-server` and Postgres 17, run as your own user with their files in
`.stair/local/`. `npm install` downloads both. They listen on `127.0.0.1` only, on ports chosen at
each start. Delete `.stair/` to start over.

It runs [in Docker](/quickstart-open-source#with-docker) instead on Windows, on Alpine Linux, with
`STAIR_IMAGE` set, and for an app that was first set up in Docker. There, set
`STAIR_IMAGE=juanmartinvarela/stair-server:0.2.0-rc.1`, the published server image.

Run `npx stair` only inside an app that has `stairlabs`. Elsewhere it downloads an unrelated
package of that name.

### Analytical tables

The local server has no analytical tables, so `stair dev` refuses a `lakeTable` or a
`materializedView` there. Run a server with Docker Compose and [turn the lake on](/guides/lake), then
point `stair dev` at it with `STAIR_URL` and `STAIR_ADMIN_TOKEN`.

### Start your app too

```sh
npx stair dev --start "next dev"
```

starts your app too, once everything is ready, with the three values set.

### Sample rows

Put them in `stair/seed.json`, one list of rows per table:

```json
{ "notes": [{ "id": "ana-1", "owner": "sample:ana", "body": "Buy milk", "created_at": "2026-01-01T09:00:00Z" }] }
```

`dev` inserts them once, when it creates a new local project. Tables load in the file's order. It
does not load them into a local project that already exists, or into a project on a named server.
To load them again, delete `.stair/`, which removes the local rows. For a server in Docker, the old
rows stay behind in Docker's volumes.

## Test

```sh
npx stair test
```

This starts a new local server, applies your code, loads `stair/seed.json`, runs `node --test` with
`STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN` set, and removes the server with its rows. It exits
with the command's code and needs no token, so it can run in CI. A CI job that runs as root needs a
server in Docker, because Postgres does not run as root. `--cmd "<command>"` runs another command. An app with Lake tables or materialized views cannot be tested this way, because
the local server has no Lake.

A test is ordinary TypeScript or JavaScript that uses the client. Call a function by its server
name: `removeNoteOf` is `remove_note_of`.

```js
import assert from "node:assert/strict";
import { test } from "node:test";
import { Client } from "stairlabs";

test("Ana cannot delete Ben's note", async () => {
  const stair = new Client();
  await stair.function("remove_note_of").call({ who: "sample:ana", note: "ben-1" });
  const notes = await stair.function("notes_of").call({ who: "sample:ben" });
  assert.deepEqual(notes.map((note) => note.id), ["ben-1"]);
});
```

To use analytical tables, point `dev` at your own server with
`STAIR_URL` and `STAIR_ADMIN_TOKEN`. `dev` removes what you delete from the code without asking,
which is why it refuses to run on a production project.

## Watch function runs

In a second terminal, from the app's folder:

```sh
npx stair logs
```

It prints the latest runs, then new ones until you press Ctrl-C:

```
12:04:11  ok      function place_order  40ms
12:04:19  FAILED  function place_order  12ms  constraint
```

A failure shows its error code. Your app gets the full error from its own call.

With the local server, `stair dev` must be running, and a run appears within a few seconds. For
another server, set `STAIR_URL`, `STAIR_ORG` and `STAIR_TOKEN`, which are the app's own values and
not the admin token. A server with a Lake can take a minute or more.

## Set up production

Run once, from the app's folder, with a project admin's token:

```sh
export STAIR_URL=https://stair.example.com
export STAIR_ADMIN_TOKEN=<token>
npx stair init --app shop
```

It creates the project (or takes one with `--org <id>`), makes the app's runtime key and a deploy key,
and writes `stair.json`. Add `--organization <id>` to create it inside an organization, which the
enterprise edition requires for a person.

It prints four values once:

| Value | For |
|---|---|
| `STAIR_URL`, `STAIR_ORG`, `STAIR_TOKEN` | The running app |
| `STAIR_DEPLOY_KEY` | Production builds only |

## Deploy

Put the deploy in front of your build command:

```sh
stair deploy --cmd "next build"
```

It compiles `stair/`, shows the plan, runs your build, and applies only if the build passes. Without
a deploy key, or in a Vercel or Netlify preview, it builds and applies nothing.

| Flag | Meaning |
|---|---|
| `--cmd "<build>"` | Your build command |
| `--wait <seconds>` | How long to wait for new objects. Default 300 |
| `--allow-index-lock` | Allow a new index on an existing table, which blocks its writes while it builds |
| `--confirm-destructive` | Allow removing a function, schedule, view or a synced table's `from` |
| `--as-admin` | Apply with an admin token and run no build |

Exit codes: `0` done, `1` refused or failed, `2` usage error, or your build's own code.

`npx stair plan` shows the plan and applies nothing. Do not give the deploy key to pull request
builds.

### Changes a deploy key cannot make

The server refuses some changes from a deploy key, such as changing what fills a synced table. The
build stops and says an org admin applies this change. An admin then runs, on the merged commit:

```sh
STAIR_ADMIN_TOKEN=<admin token> npx stair deploy --as-admin
```

The database changes before the site does, so deploy the site right after.

## Tables

| Builder | Makes |
|---|---|
| `table(name, columns)` | An operational table. `.key(…)`, `.index(columns, { where })` |
| `lakeTable(name, columns)` | An [analytical table](/guides/lake). `.appendOnly()`, `.partitionBy(column)` |
| `table(name, { key, from, columns })` | A [synced table](/guides/synced-tables) |
| `.dataset(name)` | The group that grants can name |

Column builders: `c.integer()`, `c.bigint()`, `c.double()`, `c.text()`, `c.varchar()`, `c.boolean()`,
`c.timestamp()`, `c.timestamptz()`, `c.bytea()`. Add `.key()`, `.notNull()` or `.index()`.

The string is the table's name, so renaming a variable changes nothing.

## Functions

`query` makes a read-only function and `write` one that can change data. The export name becomes the
function name: `openOrdersFor` is `open_orders_for`.

The body returns short forms or a [Kysely](https://kysely.dev) query:

```ts
orders.where({ customer: who })
orders.insert({ id: order_id, customer: who })
orders.update({ status: "closed" }).where({ id: order_id })
orders.delete().where({ id: order_id })
```

A short form takes the same filters, `order` and `limit` as the client, so most functions need no
query builder:

```ts
orders.where({ customer: who }).order("created_at", { desc: true }).limit(50)
orders.where({ status: "open" }).gte("total", least)
orders.order("created_at").limit(10)                    // no `where` needed
orders.delete().where({ status: "closed" }).lt("created_at", before)
stock.update({ left_count: sql<number>`left_count - 1` }).where({ item: sku })
```

For joins and grouping, use the builder:

```ts
export const totalsByCustomer = query({
  args: { since: c.timestamptz() },
  body: ({ since }, db) =>
    db
      .selectFrom("orders")
      .select((eb) => ["customer", eb.cast(eb.fn.sum("total"), "double precision").as("spent")])
      .where("created_at", ">=", since)
      .groupBy("customer"),
});
```

- Cast computed columns to a type, except `count`, `min` and `max`.
- A `write` may return a list; the statements run in order in one transaction, and the last one gives
  the reply.
- `fail(message, { unless })` rolls the call back unless a read finds a row, or a condition is
  true: `fail("out of stock", { unless: stock.where({ item: sku }).gte("left_count", 0) })`.
- The body runs once, at deploy time, to print SQL. It may use only its arguments, the builders and
  literal constants: no `process.env`, no `if` on an argument.

### Run a function later

```ts
export const holdOrder = write({
  args: { order_no: c.bigint(), buyer: c.text() },
  body: ({ order_no, buyer }) => [
    orders.insert({ id: order_no, customer: buyer, status: "open" }),
    runAfter("15m", expireOrder, { order_no }),
  ],
});
```

`runAt(time, target, args)` takes a time instead of a delay.

## Schedules and pipelines

```ts
import { every, materializedView, onChange } from "stairlabs/declare";

export const viewsPerPath = materializedView("views_per_path", {
  tables: [pageViews],
  body: (_run, db) =>
    db
      .selectFrom("page_views")
      .select((eb) => ["path", eb.cast<number>(eb.fn.countAll(), "bigint").as("views")])
      .groupBy("path"),
});

export const viewsPerPathOnNewViews = onChange(pageViews, viewsPerPath);   // or every("1h", viewsPerPath)
```

Views that must refresh together go in one `pipeline([…])`, which takes the trigger in their
place.

See [Schedules and pipelines](/guides/pipelines) for what each does.

## Change structure safely

Production tables only grow, unless you retire one by name:

```ts
import { retired } from "stairlabs/declare";
export const oldOrders = retired("old_orders");
```

| Change | What `deploy` does |
|---|---|
| Add a table or a nullable column at the end | Applies |
| Remove a table from the code | Stops and names the `retired()` line to add. Retired tables keep their data |
| Add an index to an existing table | Stops without `--allow-index-lock` |
| Change a function | Applies. It loses its grants, and the plan names them |
| Remove a function, schedule or view | Stops without `--confirm-destructive` |

Do not leave `--confirm-destructive` in a saved build command.
