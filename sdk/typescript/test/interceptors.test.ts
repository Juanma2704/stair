// SPDX-License-Identifier: Apache-2.0
// Interceptors per attempt, token masked, read-only on signed URLs and in `onReply` (PD10, V32).

import assert from "node:assert/strict";
import { test } from "node:test";

import { Session } from "../src/core.js";
import { Driver } from "../src/driver.ts";
import {
  Client,
  InvalidRequestError,
  RetryableError,
  type Interceptor,
  type ReplyView,
  type RequestView,
} from "../src/index.ts";
import { loadCore } from "../src/runtime.ts";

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

const SIGNED_PUT = "https://store.test/stair-local/acme/0b6f?X-Amz-Signature=abc123";
const SIGNED_GET = "https://store.test/stair-local/acme/obj-7?X-Amz-Signature=def456";
const FILE = {
  path: "reports/q3.pdf",
  version: "6a1f0c2e-3b4d-4e5f-8a9b-0c1d2e3f4a5b",
  size: 5,
  sha256: "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
  content_type: "application/pdf",
  is_delete_marker: false,
  created_at: "2026-12-16T10:00:00Z",
  archived_at: null,
};

/** Upload issue, signed PUT, register, download issue and signed GET. */
function fileRoutes(server: Canned): Canned {
  const signedPut = {
    method: "PUT",
    url: SIGNED_PUT,
    expires_at: "2026-12-16T10:15:00Z",
    headers: { "content-length": "5", "content-type": "application/pdf", "if-none-match": "*" },
  };
  const signedGet = { method: "GET", url: SIGNED_GET, headers: {}, expires_at: "2026-12-16T10:15:00Z" };
  return server
    .add("POST", `${API}/files/uploads`, json(201, { upload_id: "0b6f", url: signedPut }))
    .add("PUT", "/stair-local/acme/0b6f", bytes(200, null, { ETag: '"e1"' }))
    .add("POST", `${API}/files/uploads/0b6f/register`, json(200, FILE))
    .add("GET", `${API}/files/download`, json(200, signedGet))
    .add("GET", "/stair-local/acme/obj-7", bytes(200, new TextEncoder().encode("hello"), { "Content-Type": "application/pdf" }));
}

interface Seen {
  operation: string;
  attempt: number;
  signed: boolean;
  headers: Record<string, string>;
}

class Recorder implements Interceptor {
  readonly requests: Seen[] = [];
  readonly replies: [number, number][] = [];
  readonly #change: ((request: RequestView) => void) | undefined;

  constructor(change?: (request: RequestView) => void) {
    this.#change = change;
  }

  onRequest(request: RequestView): void {
    const { operation, attempt, signed } = request;
    this.requests.push({ operation, attempt, signed, headers: Object.fromEntries(request.headers) });
    this.#change?.(request);
  }

  onReply(request: RequestView, reply: ReplyView): void {
    this.replies.push([request.attempt, reply.status]);
  }
}

function connect(server: Canned, interceptor: Interceptor): Promise<Client> {
  return Client.connect({ url: BASE, token: TOKEN, org: ORG, fetch: server.fetch, interceptors: [interceptor] });
}

async function rejectsInvalid(promise: Promise<unknown>): Promise<void> {
  await assert.rejects(promise, (error: unknown) => {
    assert.ok(error instanceof InvalidRequestError);
    assert.equal(error.code, "invalid_request");
    return true;
  });
}

test("three attempts give three calls numbered one to three, token masked", async () => {
  loadCore();
  const server = new Canned().add("GET", `${API}/whoami`, error(503, "unavailable", "yes"));
  const recorder = new Recorder();
  const driver = new Driver(server.fetch as typeof globalThis.fetch, [recorder], 30_000, async () => {});
  await assert.rejects(driver.run(new Session(BASE, ORG, TOKEN).whoami(), "whoami"), RetryableError);

  assert.deepEqual(
    recorder.requests.map((seen) => seen.attempt),
    [1, 2, 3],
  );
  assert.deepEqual(recorder.replies, [
    [1, 503],
    [2, 503],
    [3, 503],
  ]);
  for (const seen of recorder.requests) {
    assert.deepEqual([seen.operation, seen.signed], ["whoami", false]);
    assert.deepEqual(seen.headers, { Authorization: "Bearer ***" });
    assert.ok(!JSON.stringify(seen).includes(TOKEN));
  }
});

test("an added header is sent and the token stays", async () => {
  const server = canned();
  await connect(server, new Recorder((request) => request.headers.set("traceparent", "00-abc-01")));
  const [sent] = server.sent;
  assert.equal(sent.headers.get("traceparent"), "00-abc-01");
  assert.equal(sent.headers.get("authorization"), `Bearer ${TOKEN}`);
});

for (const name of ["Authorization", "authorization"]) {
  test(`setting ${name} throws before sending`, async () => {
    const server = canned();
    await rejectsInvalid(connect(server, new Recorder((request) => request.headers.set(name, "Bearer other"))));
    assert.equal(server.sent.length, 0);
  });
}

test("removing Authorization throws before sending", async () => {
  const server = canned();
  await rejectsInvalid(connect(server, new Recorder((request) => request.headers.delete("Authorization"))));
  assert.equal(server.sent.length, 0);
});

test("any change on a signed view throws, and neither the PUT nor register is sent", async () => {
  const server = fileRoutes(canned());
  const recorder = new Recorder((request) => {
    if (request.signed) {
      request.headers.set("x-extra", "1");
    }
  });
  const client = await connect(server, recorder);
  await rejectsInvalid(client.files.upload("reports/q3.pdf", new TextEncoder().encode("hello")));
  assert.equal(server.to("PUT", "/stair-local/acme/0b6f").length, 0);
  assert.equal(server.to("POST", `${API}/files/uploads/0b6f/register`).length, 0);
  assert.deepEqual(
    recorder.requests.map((seen) => [seen.operation, seen.signed]),
    [
      ["whoami", false],
      ["upload", false],
      ["upload", true],
    ],
  );
  assert.equal("Authorization" in (recorder.requests.at(-1)?.headers ?? {}), false);
});

test("signed requests reach interceptors read-only", async () => {
  const server = fileRoutes(canned());
  const recorder = new Recorder();
  const client = await connect(server, recorder);
  await client.files.download("reports/q3.pdf");
  assert.deepEqual(
    recorder.requests.map((seen) => [seen.operation, seen.attempt, seen.signed]),
    [
      ["whoami", 1, false],
      ["download", 1, false],
      ["download", 2, true],
    ],
  );
  assert.deepEqual(recorder.replies.at(-1), [2, 200]);
});

test("the view is read-only in onReply", async () => {
  const server = canned();
  const lateChange: Interceptor = {
    onReply: (request) => request.headers.set("x-late", "1"),
  };
  await rejectsInvalid(connect(server, lateChange));
});
