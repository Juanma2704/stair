// SPDX-License-Identifier: Apache-2.0
// Connect, read a page of rows, page through a table and run a statement.
//
// Run with STAIR_URL, STAIR_TOKEN and STAIR_ORG set:
//   node examples/quickstart.ts orders
//   deno run --allow-env --allow-read --allow-net examples/quickstart.ts orders
//   bun examples/quickstart.ts orders

import { Client } from "../src/index.ts"; // "stairlabs" once installed

const argv = (globalThis as { process?: { argv: string[] } }).process?.argv ?? [];
const table = argv[2] ?? "orders";

const client = await Client.connect();
const me = await client.whoami();
console.log(`signed in as ${me.principal} (role ${me.role})`);
if (client.server) {
  console.log(`server ${client.server.version}, max ${client.server.limits.maxRows} rows a page`);
}

// One page, ordered. A builder is awaitable; each call returns a new builder.
const first = await client.table(table).select().order("id", { desc: true }).limit(5);
for (const row of first.rows) console.log(row);

// Every row, one page at a time.
let total = 0;
let offset = 0;
for (;;) {
  const page = await client.table(table).select("id").order("id").limit(500).offset(offset);
  total += page.rows.length;
  if (!page.hasMore) break;
  offset += page.rows.length;
}
console.log(`${table} has ${total} rows`);

// SQL with a named parameter.
const result = await client.statement(`SELECT count(*) AS n FROM "${table}" WHERE id > :min`, { min: 0 });
console.log("statement:", result.columns.map((c) => c.name), result.rows);
