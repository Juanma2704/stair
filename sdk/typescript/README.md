# stairlabs

The TypeScript SDK for stair: read and write tables, call functions, run statements, and
declare an app's tables, functions and pipelines in code that `stair deploy` applies.

Node 20.19 or later (on Node 22, 22.12 or later). Works in Node, Bun and Deno.

## Install

```sh
npm install stairlabs
```

## Start a Next.js app

```sh
npx stairlabs new shop
cd shop && npm install && npm run dev
```

This writes an app where people sign in and see only their own notes. `npm run dev` runs a stair
server on your machine and Next.js together. On Linux and macOS it needs no Docker: `npm install`
downloads the server and Postgres. On Windows it needs Docker, running.

## Add stair to an app you have

```sh
npx stairlabs init                   # with no STAIR_URL: no server, account or token
npm install && npm run dev:stair
```

It adds `stair.json`, `stair/tables.ts` and a `dev:stair` script, and replaces nothing. stair
does not know who is signed in, so only server code may reach rows.

## Read and write

```ts
import { Client } from "stairlabs";

// Reads STAIR_URL, STAIR_TOKEN and STAIR_ORG.
const client = new Client();
const page = await client.table("orders").select().order("id", { desc: true }).limit(5);
for (const row of page.rows) console.log(row);
```

## Look at the schema

```ts
const tables = await client.tables();                   // the tables this token may read
const orders = await client.table("orders").describe(); // columns, key, operators
```

## Bundlers

The Wasm core ships inside the package's JavaScript. Next.js and other bundlers need no
setting for it.

An app or LLM agent that only reads some tables should use an API key: see
`docs/guides/agent-apps.md`.

## Declare and deploy

```ts
// stair/orders.ts
import { c, query, table } from "stairlabs/declare";

export const orders = table("orders", { id: c.bigint().key(), customer: c.text(), status: c.text() });

export const openOrdersFor = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who, status: "open" }),
});
```

Server code calls them as a Convex app calls its functions. `stair dev` and `stair deploy` write
`stair/_generated/api.ts`; commit it. A call is one request, typed from the declarations:

```ts
import { Client } from "stairlabs";
import { api } from "@/stair/_generated/api";
import { orders } from "@/stair/tables";

const client = new Client(); // reads STAIR_URL, STAIR_TOKEN and STAIR_ORG at the first use
const open = await client.query(api.orders.openOrdersFor, { who: "ada" });
await client.write(api.orders.closeOrder, { id: 1 });
await client.table(orders).select("id,status").eq("customer", "ada");
```

```sh
npx stair dev                      # a stair server on your machine; applies on save
npx stair test                     # a new local server with stair/seed.json, then node --test
npx stair init --app shop          # once, with STAIR_URL and STAIR_ADMIN_TOKEN
npx stair plan                     # show the plan; applies nothing
npx stair deploy --cmd "npm run build"
```

## Entry points

| Import | What it holds |
|---|---|
| `stairlabs` | `Client`: `query`, `write`, tables, statements, files |
| `stairlabs/declare` | Builders for tables, synced tables, functions, schedules, views and pipelines |
| `stairlabs/config` | `OrgConfig`: read, plan and apply an org document |
| `stairlabs/testing` | Test helpers |
| `stair` (bin) | `stair init`, `stair deploy`, `stair plan`, `stair dev`, `stair test` |

## Documentation

The guides live in the repository's `docs/guides/`: `sdk-deploy.md` for declaring and
deploying, `rows.md` for reading and writing rows.

License: Apache-2.0.
