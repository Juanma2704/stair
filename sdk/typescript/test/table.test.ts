// SPDX-License-Identifier: Apache-2.0
// Builders against a fake `fetch`: filters, order, paging, thenables, writes, client checks.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Client, InvalidRequestError } from "../src/index.ts";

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

const TABLE = `${API}/tables/orders`;
const decode = (sent: Sent | undefined): unknown => JSON.parse(new TextDecoder().decode(sent?.body));

async function connect(server: Canned): Promise<Client> {
  return Client.connect({ url: BASE, token: TOKEN, org: ORG, fetch: server.fetch });
}

function query(server: Canned): string {
  return server.to("GET", TABLE).at(-1)?.url.search.slice(1) ?? "";
}

test("read methods encode each filter, order and page", async () => {
  const server = canned().add("GET", TABLE, json(200, []));
  const client = await connect(server);
  const result = await client
    .table("orders")
    .select("id,name")
    .eq("id", 1)
    .neq("id", 2)
    .gt("id", 3)
    .gte("id", 4)
    .lt("id", 5)
    .lte("id", 6)
    .like("name", "a*")
    .ilike("name", "b*")
    .in("id", [7, 8])
    .is("name", null)
    .order("id", { desc: true, nulls: "last" })
    .order("name")
    .limit(10)
    .offset(20);
  assert.deepEqual(result.rows, []);
  assert.equal(
    query(server),
    "select=id%2Cname&id=eq.1&id=neq.2&id=gt.3&id=gte.4&id=lt.5&id=lte.6" +
      "&name=like.a%2A&name=ilike.b%2A&id=in.%287%2C8%29&name=is.null" +
      "&order=id.desc.nullslast%2Cname&limit=10&offset=20",
  );
});

test("each builder method returns a new read, and a read runs again", async () => {
  const server = canned().add("GET", TABLE, json(200, []));
  const base = (await connect(server)).table("orders").select();
  const filtered = base.eq("id", 1).order("id");
  assert.notEqual(filtered, base);
  await base;
  assert.equal(query(server), "");
  await filtered;
  assert.equal(query(server), "id=eq.1&order=id");
  await filtered.execute();
  assert.equal(query(server), "id=eq.1&order=id");
});

test("a read returns rows, hasMore and the schema revision", async () => {
  const rows = [{ id: 1, name: "a" }, { id: 2, name: null }];
  const link = { "Stair-Schema-Revision": "7", Link: `<${TABLE}?offset=2>; rel="next"` };
  const server = canned().add("GET", TABLE, json(200, rows, link));
  const result = await (await connect(server)).table("orders").select("*").limit(2);
  assert.deepEqual(result, { rows, hasMore: true, schemaRevision: 7 });
  assert.equal(server.to("GET", TABLE)[0].url.searchParams.has("select"), false);
});

for (const [label, value] of [
  ["a bigint", 1n],
  ["NaN", Number.NaN],
  ["Infinity", Number.POSITIVE_INFINITY],
  ["a function", () => 1],
] as const) {
  test(`a filter value of ${label} throws before sending`, async () => {
    const server = canned();
    const table = (await connect(server)).table("orders");
    assert.throws(() => table.select().eq("id", value as never), (error: unknown) => {
      assert.ok(error instanceof InvalidRequestError);
      assert.equal(error.code, "invalid_filter");
      return true;
    });
    assert.equal(server.to("GET", TABLE).length, 0);
  });
}

test("insert and upsert send the rows and resolve undefined", async () => {
  const server = canned().add("POST", TABLE, bytes(201));
  const table = (await connect(server)).table("orders");
  assert.equal(await table.insert([{ id: 1 }]), undefined);
  assert.equal(await table.upsert([{ id: 2 }], { onConflict: ["id"] }).execute(), undefined);
  const [insert, upsert] = server.to("POST", TABLE);
  assert.deepEqual(decode(insert), [{ id: 1 }]);
  assert.deepEqual(decode(upsert), [{ id: 2 }]);
  assert.equal(upsert.url.searchParams.get("on_conflict"), "id");
  assert.equal(upsert.headers.get("prefer"), "resolution=merge-duplicates");
});

test("a Date in a row is sent as its ISO text, which every timestamp column takes", async () => {
  const server = canned().add("POST", TABLE, bytes(201));
  const table = (await connect(server)).table("orders");
  assert.equal(await table.insert([{ id: 1, at: new Date(Date.UTC(2026, 11, 21, 21, 29, 50, 123)) }]), undefined);
  const [insert] = server.to("POST", TABLE);
  assert.deepEqual(decode(insert), [{ id: 1, at: "2026-12-21T21:29:50.123Z" }]);
});

test("update and delete send their filter", async () => {
  const server = canned()
    .add("PATCH", TABLE, bytes(204, undefined, { "content-range": "*/0" }))
    .add("DELETE", TABLE, bytes(204, undefined, { "content-range": "*/2" }));
  const table = (await connect(server)).table("orders");
  assert.equal(await table.update({ name: "b" }).eq("id", 1), 0);
  assert.equal(await table.delete().in("id", [1, 2]), 2);
  const [update] = server.to("PATCH", TABLE);
  assert.equal(update.url.search, "?id=eq.1");
  assert.deepEqual(decode(update), { name: "b" });
  assert.equal(server.to("DELETE", TABLE)[0].url.searchParams.get("id"), "in.(1,2)");
});

test("update and delete refuse an empty filter before sending", async () => {
  const server = canned();
  const table = (await connect(server)).table("orders");
  for (const write of [table.update({ name: "b" }), table.delete()]) {
    await assert.rejects(write.execute(), (error: unknown) => {
      assert.ok(error instanceof InvalidRequestError);
      assert.equal(error.code, "invalid_filter");
      return true;
    });
  }
  assert.deepEqual(
    server.sent.map((sent) => sent.url.pathname),
    [`${API}/whoami`],
  );
});

test("rows that are not JSON throw invalid_record before sending", async () => {
  const table = (await connect(canned())).table("orders");
  for (const write of [() => table.insert([{ id: 1n }]), () => table.update({ id: Number.NaN })]) {
    assert.throws(write, (error: unknown) => {
      assert.ok(error instanceof InvalidRequestError);
      assert.equal(error.code, "invalid_record");
      return true;
    });
  }
});

test("select takes the columns in one string, and none, * or undefined is every column", async () => {
  const server = canned().add("GET", TABLE, json(200, []));
  const table = (await connect(server)).table("orders");

  await table.select("id,name");
  await table.select();
  await table.select("*");
  await table.select(undefined as never);

  assert.deepEqual(server.to("GET", TABLE).map((sent) => sent.url.searchParams.get("select")), ["id,name", null, null, null]);
});
