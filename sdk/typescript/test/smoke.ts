// SPDX-License-Identifier: Apache-2.0
// One connect and one read against a fake `fetch`, run with `bun test/smoke.ts` and
// `deno run --allow-read --allow-env test/smoke.ts` (V37). It also proves that `initSync` loads
// the core in each runtime. A thrown error is the failure.

import { Client } from "../src/index.ts";

const API = "/v1/orgs/acme";
const LIMITS = { max_rows: 1000, max_body_rows: 1000, max_body_bytes: 1048576, max_in_list: 100 };
const WHOAMI = {
  principal: "user:svc",
  superadmin: false,
  role: "admin",
  server: { version: "0.1.0", features: ["files"], limits: LIMITS },
};
const DESCRIBE = {
  name: "orders",
  kind: "operational",
  write_mode: "upsert",
  schema_revision: 7,
  key: ["id"],
  warnings: [],
  columns: [{ name: "id", type: "bigint", nullable: false, key: true, operators: ["eq"] }],
  operations: {
    read: { allowed: true, select: true, order: true, limit: true, offset: true, or: true },
    insert: true,
    upsert: { allowed: true, on_conflict_required: false },
    update: true,
    delete: true,
    representation: true,
    idempotency_key: true,
  },
  limits: { max_rows: 1000, max_body_rows: 1000, max_in_list: 100 },
};
const ROWS = [{ id: 1 }];
const REPLIES: Record<string, unknown> = {
  [`${API}/whoami`]: WHOAMI,
  [`${API}/tables/orders/describe`]: DESCRIBE,
  [`${API}/tables/orders`]: ROWS,
};

const sent: string[] = [];

async function fakeFetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response> {
  const url = new URL(String(input));
  sent.push(`${init?.method} ${url.pathname}${url.search}`);
  if (init?.redirect !== "manual" || !(url.pathname in REPLIES)) {
    return new Response(null, { status: 500 });
  }
  const headers = { "Content-Type": "application/json", "Stair-Schema-Revision": "7" };
  return new Response(JSON.stringify(REPLIES[url.pathname]), { status: 200, headers });
}

const client = await Client.connect({ url: "http://stair.test", token: "tok-secret", org: "acme", fetch: fakeFetch });
const result = await client.table("orders").select("id").eq("id", 1).limit(1);

const expected = JSON.stringify({ rows: ROWS, hasMore: false, schemaRevision: 7 });
if (client.server?.version !== "0.1.0" || JSON.stringify(result) !== expected) {
  throw new Error(`smoke: unexpected result ${JSON.stringify(result)}`);
}
const requests = [`GET ${API}/whoami`, `GET ${API}/tables/orders/describe`, `GET ${API}/tables/orders?select=id&id=eq.1&limit=1`];
if (JSON.stringify(sent) !== JSON.stringify(requests)) {
  throw new Error(`smoke: unexpected requests ${JSON.stringify(sent)}`);
}
