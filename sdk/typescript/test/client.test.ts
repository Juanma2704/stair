// SPDX-License-Identifier: Apache-2.0
// `Client` against a fake `fetch`: connect, env, refusals, token, redirects, statements,
// `ParamValue` mapping, functions (V31, V33, V34), and declarations (P19.3 V35).

import assert from "node:assert/strict";
import { test } from "node:test";
import { inspect } from "node:util";

import { c as col, materializedView as declareView, query as declareQuery, table as declareTable, write as declareWrite } from "../src/declare/index.ts";
import { anyApi, type ApiFromModule, Client, InvalidRequestError, NotFoundError, PermissionDeniedError, StairError } from "../src/index.ts";

const BASE = "http://stair.test";
const ORG = "acme";
const TOKEN = "tok-secret";
const API = `/v1/orgs/${ORG}`;
const LIMITS = { max_rows: 1000, max_body_rows: 1000, max_body_bytes: 1048576, max_in_list: 100 };
const SERVER = { version: "0.1.0", features: ["files"], limits: LIMITS };
const WHOAMI = { principal: "user:svc", superadmin: false, role: "admin", right: "writer", server: SERVER };
const OPERATORS = ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is", "like", "ilike"];
const DESCRIBE = {
  name: "orders",
  kind: "operational",
  write_mode: "upsert",
  schema_revision: 7,
  key: ["id"],
  warnings: [],
  columns: [
    { name: "id", type: "bigint", nullable: false, key: true, operators: OPERATORS },
    { name: "name", type: "varchar", nullable: true, key: false, operators: OPERATORS },
  ],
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

interface Sent {
  method: string;
  url: URL;
  headers: Headers;
  body: Uint8Array | undefined;
  redirect: RequestRedirect | undefined;
  signal: AbortSignal;
}
type Respond = (sent: Sent) => Response | Promise<Response>;

function json(status: number, body: unknown, headers: Record<string, string> = {}): Respond {
  return () => new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json", ...headers } });
}

function bytes(status: number, body: Uint8Array | null = null, headers: Record<string, string> = {}): Respond {
  return () => new Response(body, { status, headers });
}

function error(status: number, code: string, retryable = "no"): Respond {
  return json(status, { code, message: `${code} message`, details: null, hint: "", retryable, retry_after_ms: null });
}

/** A fake `fetch` that routes by method and path; each route answers its replies in order and
 * repeats the last one. Every request is kept in `sent`. */
class Canned {
  readonly routes = new Map<string, Respond[]>();
  readonly sent: Sent[] = [];

  add(method: string, path: string, ...replies: Respond[]): this {
    this.routes.set(`${method} ${path}`, replies);
    return this;
  }

  readonly fetch = async (input: string, init: RequestInit): Promise<Response> => {
    const sent: Sent = {
      method: init.method ?? "GET",
      url: new URL(input),
      headers: new Headers(init.headers),
      body: init.body as Uint8Array | undefined,
      redirect: init.redirect,
      signal: init.signal as AbortSignal,
    };
    this.sent.push(sent);
    const replies = this.routes.get(`${sent.method} ${sent.url.pathname}`) ?? [error(404, "not_found")];
    const respond = replies.length > 1 ? (replies.shift() as Respond) : replies[0];
    return respond(sent);
  };

  to(method: string, path: string): Sent[] {
    return this.sent.filter((sent) => sent.method === method && sent.url.pathname === path);
  }
}

function canned(): Canned {
  return new Canned()
    .add("GET", `${API}/whoami`, json(200, WHOAMI))
    .add("GET", `${API}/tables/orders/describe`, json(200, DESCRIBE, { "Stair-Schema-Revision": "7" }));
}

const OPTIONS = { url: BASE, token: TOKEN, org: ORG };
const ENV = ["STAIR_URL", "STAIR_TOKEN", "STAIR_ORG"] as const;
const STATEMENT_REPLY = {
  status: { state: "SUCCEEDED" },
  manifest: {
    format: "JSON_ARRAY",
    schema: {
      column_count: 2,
      columns: [
        { name: "id", type_name: "BIGINT", position: 0 },
        { name: "name", type_name: "STRING", position: 1 },
      ],
    },
    total_row_count: 1,
    truncated: true,
    sources: [{ table: "orders", engine: "postgres", schema_revision: 7, mirror_position: null }],
  },
  result: { row_count: 1, data_array: [[1, "a"]] },
};

function withEnv(values: Partial<Record<(typeof ENV)[number], string>>, run: () => Promise<void>): Promise<void> {
  const saved = ENV.map((name) => [name, process.env[name]] as const);
  for (const name of ENV) {
    delete process.env[name];
  }
  Object.assign(process.env, values);
  return run().finally(() => {
    for (const [name, value] of saved) {
      if (value === undefined) {
        delete process.env[name];
      } else {
        process.env[name] = value;
      }
    }
  });
}

test("connect runs whoami with the token, no redirects, and reads the server facts", async () => {
  const server = canned();
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });

  const [sent] = server.sent;
  assert.equal(server.sent.length, 1);
  assert.equal(sent.method, "GET");
  assert.equal(sent.url.href, `${BASE}${API}/whoami`);
  assert.equal(sent.headers.get("authorization"), `Bearer ${TOKEN}`);
  assert.equal(sent.redirect, "manual");
  assert.equal(client.server?.version, "0.1.0");
  assert.deepEqual([...(client.server?.features ?? [])], ["files"]);
  assert.deepEqual(client.server?.limits, { maxRows: 1000, maxBodyRows: 1000, maxBodyBytes: 1048576, maxInList: 100 });
});

test("connect reads STAIR_URL, STAIR_TOKEN and STAIR_ORG when options are absent", async () => {
  const server = canned();
  await withEnv({ STAIR_URL: BASE, STAIR_TOKEN: TOKEN, STAIR_ORG: ORG }, async () => {
    await Client.connect({ fetch: server.fetch });
  });
  assert.equal(server.sent[0].url.href, `${BASE}${API}/whoami`);
  assert.equal(server.sent[0].headers.get("authorization"), `Bearer ${TOKEN}`);
});

for (const missing of ENV) {
  test(`connect without ${missing} throws InvalidRequestError before any request`, async () => {
    const server = canned();
    const env = { STAIR_URL: BASE, STAIR_TOKEN: TOKEN, STAIR_ORG: ORG, [missing]: "" };
    await withEnv(env, async () => {
      await assert.rejects(Client.connect({ fetch: server.fetch }), (error: unknown) => {
        assert.ok(error instanceof InvalidRequestError);
        assert.equal(error.code, "invalid_request");
        assert.match(error.message, new RegExp(missing));
        return true;
      });
    });
    assert.equal(server.sent.length, 0);
  });
}

test("connect refuses a bad URL before any request", async () => {
  const server = canned();
  await assert.rejects(Client.connect({ ...OPTIONS, url: "ftp://stair.test", fetch: server.fetch }), InvalidRequestError);
  assert.equal(server.sent.length, 0);
});

test("the client holds no token", async () => {
  const client = await Client.connect({ ...OPTIONS, fetch: canned().fetch });
  assert.ok(!inspect(client, { depth: Infinity, showHidden: true }).includes(TOKEN));
  assert.ok(!JSON.stringify(client).includes(TOKEN));
});

test("a redirect is not followed", async () => {
  const server = new Canned().add("GET", `${API}/whoami`, bytes(307, null, { Location: "http://other.test/" }));
  await assert.rejects(Client.connect({ ...OPTIONS, fetch: server.fetch }), (error: unknown) => {
    assert.ok(error instanceof StairError);
    assert.equal(error.code, "unexpected_reply");
    assert.equal(error.status, 307);
    return true;
  });
  assert.equal(server.sent.length, 1);
  assert.equal(server.sent[0].redirect, "manual");
});

test("connect maps a refused token and a wrong org", async () => {
  const refused = new Canned().add("GET", `${API}/whoami`, error(401, "unauthenticated"));
  await assert.rejects(Client.connect({ ...OPTIONS, fetch: refused.fetch }), PermissionDeniedError);
  const wrongOrg = new Canned().add("GET", `${API}/whoami`, error(404, "org_not_found"));
  await assert.rejects(Client.connect({ ...OPTIONS, fetch: wrongOrg.fetch }), NotFoundError);
});

test("connect without server facts leaves server null", async () => {
  const { server: _, ...body } = WHOAMI;
  const old = new Canned().add("GET", `${API}/whoami`, json(200, body));
  const client = await Client.connect({ ...OPTIONS, fetch: old.fetch });
  assert.equal(client.server, null);
});

test("whoami reads the body", async () => {
  const client = await Client.connect({ ...OPTIONS, fetch: canned().fetch });
  const me = await client.whoami();
  assert.equal(me.principal, "user:svc");
  assert.equal(me.superadmin, false);
  assert.equal(me.role, "admin");
  assert.deepEqual(me.raw, WHOAMI);
});

test("statement sends the SQL and row limit and returns columns, rows, truncated and sources", async () => {
  const server = canned().add("POST", `${API}/statements`, json(200, STATEMENT_REPLY));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });
  const result = await client.statement("SELECT id, name FROM orders", {}, { rowLimit: 10 });

  const [sent] = server.to("POST", `${API}/statements`);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(sent.body)), { statement: "SELECT id, name FROM orders", row_limit: 10 });
  assert.deepEqual(result, {
    columns: [
      { name: "id", typeName: "BIGINT", position: 0 },
      { name: "name", typeName: "STRING", position: 1 },
    ],
    rows: [[1, "a"]],
    truncated: true,
    sources: [{ table: "orders", engine: "postgres", schemaRevision: 7, mirrorPosition: null }],
  });
});

async function statementParams(server: Canned, params: Record<string, unknown>): Promise<Record<string, [string, string]>> {
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });
  await client.statement("SELECT :p", params as Record<string, never>);
  const sent = server.to("POST", `${API}/statements`).at(-1);
  const body = JSON.parse(new TextDecoder().decode(sent?.body)) as { parameters: { name: string; type: string; value: string }[] };
  return Object.fromEntries(body.parameters.map((param) => [param.name, [param.type, param.value]]));
}

test("param values map in the program order", async () => {
  const server = canned().add("POST", `${API}/statements`, json(200, STATEMENT_REPLY));
  const sent = await statementParams(server, {
    flag: true,
    count: 1,
    big: 2n ** 63n - 1n,
    unsafe: 2 ** 53,
    ratio: 1.5,
    label: "x",
    at: new Date(Date.UTC(2026, 11, 16, 10, 30, 5, 7)),
    typed: { value: "7", type: "INT" },
  });
  assert.deepEqual(sent, {
    flag: ["BOOLEAN", "true"],
    count: ["INT", "1"],
    big: ["INT", String(2n ** 63n - 1n)],
    unsafe: ["DOUBLE", "9007199254740992.0"],
    ratio: ["DOUBLE", "1.5"],
    label: ["STRING", "x"],
    at: ["TIMESTAMP", "2026-12-16T10:30:05.007000"],
    typed: ["INT", "7"],
  });
});

for (const [label, value] of [
  ["2n ** 63n", 2n ** 63n],
  ["-(2n ** 63n) - 1n", -(2n ** 63n) - 1n],
  ["an array", [1]],
  ["null", null],
  ["undefined", undefined],
  ["bytes", new Uint8Array([1])],
  ["an unknown typed parameter", { value: "1", type: "MONEY" }],
] as const) {
  test(`a param of ${label} throws InvalidRequestError before sending`, async () => {
    const server = canned();
    const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });
    await assert.rejects(client.statement("SELECT :p", { p: value as never }), (error: unknown) => {
      assert.ok(error instanceof InvalidRequestError);
      assert.equal(error.code, "invalid_filter");
      return true;
    });
    assert.equal(server.to("POST", `${API}/statements`).length, 0);
  });
}

test("function call sends its arguments and returns rows, or null for void", async () => {
  const server = canned()
    .add("POST", `${API}/functions/top`, json(200, [{ id: 1 }]))
    .add("POST", `${API}/functions/bump`, bytes(204));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });

  assert.deepEqual(await client.function("top").call({ n: 3 }), [{ id: 1 }]);
  assert.equal(await client.function("bump").call(), null);
  const decode = (sent: Sent | undefined) => JSON.parse(new TextDecoder().decode(sent?.body));
  assert.deepEqual(decode(server.to("POST", `${API}/functions/top`)[0]), { n: 3 });
  assert.deepEqual(decode(server.to("POST", `${API}/functions/bump`)[0]), {});
});

// --- declarations (P19.3 PD3, V35) ---------------------------------------------------------

const ordersDecl = declareTable("orders", { id: col.bigint().key(), status: col.text() });
const openOrdersFor = declareQuery({ args: { who: col.text() }, body: ({ who }) => ordersDecl.where({ status: who }) });
const closeOrder = declareWrite({ args: { id: col.bigint() }, body: ({ id }) => ordersDecl.delete().where({ id }) });

test("table(decl) uses the declaration's label", async () => {
  const server = canned().add("GET", `${API}/tables/orders`, json(200, [{ id: 1, name: "a" }]));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });

  await client.table(ordersDecl).select("*").limit(1);

  assert.equal(server.to("GET", `${API}/tables/orders`).length, 1);
});

test("table(decl) takes a synced table", async () => {
  const server = canned().add("GET", `${API}/tables/orders`, json(200, [{ id: 1, note: "a" }]));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });
  const view = declareView("score_view", { body: (_run, db) => db.selectFrom("orders").select(["id"]) });
  const scores = declareTable("orders", { key: ["id" as never], from: view, columns: { note: col.text() } });

  await client.table(scores).select("*").limit(1);

  assert.equal(server.to("GET", `${API}/tables/orders`).length, 1);
});

test("tables lists every page and describe reads one table", async () => {
  const row = { name: "orders", kind: "operational", schema_revision: 7, warnings: [] };
  const server = canned().add("GET", `${API}/tables`, json(200, [row]), json(200, []));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });

  assert.deepEqual(await client.tables(), [{ name: "orders", kind: "operational", schemaRevision: 7, warnings: [] }]);
  assert.deepEqual(
    server.to("GET", `${API}/tables`).map((sent) => sent.url.searchParams.get("offset")),
    ["0", "1"],
  );

  const described = await client.table("orders").describe();
  assert.equal(described.schemaRevision, 7);
  assert.deepEqual(described.key, ["id"]);
  assert.deepEqual(described.columns, DESCRIBE.columns);
  assert.deepEqual(described.raw, DESCRIBE);
});

// --- query and write by reference (P19.10 D1–D3, D6, CL-1–CL-3) ---------------------------

const orderModule = { openOrdersFor, closeOrder, helper: () => 1, LIMIT: 3 };
const api = anyApi as { orders: ApiFromModule<typeof orderModule> };

/** Runs `run` with `NODE_ENV` as `value`. */
async function withNodeEnv(value: string, run: () => Promise<void>): Promise<void> {
  const saved = process.env.NODE_ENV;
  process.env.NODE_ENV = value;
  try {
    await run();
  } finally {
    if (saved === undefined) {
      delete process.env.NODE_ENV;
    } else {
      process.env.NODE_ENV = saved;
    }
  }
}

test("new Client() reads no setting and sends nothing until the first use", async () => {
  await withEnv({}, async () => {
    const server = canned().add("POST", `${API}/functions/close_order`, bytes(204));
    const client = new Client({ fetch: server.fetch });

    await assert.rejects(client.write(api.orders.closeOrder, { id: 7 }), (error: unknown) => {
      assert.ok(error instanceof InvalidRequestError);
      assert.match(error.message, /STAIR_URL/);
      return true;
    });
    assert.throws(() => client.files, InvalidRequestError);
    assert.equal(server.sent.length, 0);

    // A failed open is tried again at the next use.
    Object.assign(process.env, { STAIR_URL: BASE, STAIR_TOKEN: TOKEN, STAIR_ORG: ORG });
    assert.equal(await client.write(api.orders.closeOrder, { id: 7 }), null);
    assert.equal(server.sent.length, 1);
  });
});

test("query and write are one keyed POST to the function's name, with no whoami", async () => {
  const server = canned()
    .add("POST", `${API}/functions/open_orders_for`, json(200, [{ id: 7 }]))
    .add("POST", `${API}/functions/close_order`, bytes(204));
  const client = new Client({ ...OPTIONS, fetch: server.fetch });

  assert.deepEqual(await client.query(api.orders.openOrdersFor, { who: "ana" }), [{ id: 7 }]);
  assert.deepEqual(server.sent.map((sent) => [sent.method, sent.url.pathname]), [["POST", `${API}/functions/open_orders_for`]]);
  assert.equal(await client.write(api.orders.closeOrder, { id: 7 }), null);
  assert.equal(server.sent.length, 2);
  const [first, second] = server.sent.map((sent) => sent.headers.get("idempotency-key"));
  assert.ok(first && second && first !== second);
  assert.equal(client.server, null);
});

test("client.query takes the name from the last part of the reference, and refuses anything else", async () => {
  const server = canned()
    .add("GET", `${API}/whoami`, json(200, WHOAMI))
    .add("POST", `${API}/functions/open_orders_for`, json(200, []));
  const client = await Client.connect({ ...OPTIONS, fetch: server.fetch });
  const nested = anyApi as { admin: { orders: ApiFromModule<typeof orderModule> } };

  await client.query(nested.admin.orders.openOrdersFor, { who: "ana" });
  assert.equal(server.to("POST", `${API}/functions/open_orders_for`).length, 1);
  await assert.rejects(client.query(openOrdersFor as never, { who: "ana" } as never), InvalidRequestError);
  assert.equal(server.sent.length, 2);
});

test("in development a call waits for its deploy; elsewhere PGRST202 comes at once", async () => {
  const missing = error(404, "PGRST202");
  const path = `${API}/functions/open_orders_for`;
  await withNodeEnv("development", async () => {
    const server = canned().add("POST", path, missing, missing, json(200, [{ id: 7 }]));
    const rows = await new Client({ ...OPTIONS, fetch: server.fetch }).query(api.orders.openOrdersFor, { who: "ana" });
    assert.deepEqual(rows, [{ id: 7 }]);
    assert.equal(server.sent.length, 3);
  });
  await withNodeEnv("production", async () => {
    const server = canned().add("POST", path, missing);
    await assert.rejects(new Client({ ...OPTIONS, fetch: server.fetch }).query(api.orders.openOrdersFor, { who: "ana" }), (thrown: unknown) => {
      assert.ok(thrown instanceof NotFoundError);
      assert.deepEqual([thrown.code, thrown.status], ["PGRST202", 404]);
      return true;
    });
    assert.equal(server.sent.length, 1);
  });
});
