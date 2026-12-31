// SPDX-License-Identifier: Apache-2.0
// Files against a fake `fetch`: size and SHA-256 computed here, the payload sent to the signed
// URL with its signed headers only, kept download bytes (PD4, PD5).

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

const DATA = new TextEncoder().encode("hello");
const INFO = {
  path: FILE.path,
  version: FILE.version,
  size: FILE.size,
  sha256: FILE.sha256,
  contentType: FILE.content_type,
  isDeleteMarker: FILE.is_delete_marker,
  createdAt: FILE.created_at,
  archivedAt: FILE.archived_at,
};

async function connect(server: Canned): Promise<Client> {
  return Client.connect({ url: BASE, token: TOKEN, org: ORG, fetch: fileRoutes(server).fetch });
}

test("upload sends size and SHA-256, then the payload to the signed URL with its signed headers only", async () => {
  const server = canned();
  const info = await (await connect(server)).files.upload("reports/q3.pdf", DATA, { contentType: "application/pdf" });

  const [issue] = server.to("POST", `${API}/files/uploads`);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(issue.body)), {
    path: "reports/q3.pdf",
    size: 5,
    content_type: "application/pdf",
    sha256: FILE.sha256,
  });
  const [put] = server.to("PUT", "/stair-local/acme/0b6f");
  assert.equal(put.url.href, SIGNED_PUT);
  assert.deepEqual(put.body, DATA);
  assert.deepEqual([...put.headers], [
    ["content-length", "5"],
    ["content-type", "application/pdf"],
    ["if-none-match", "*"],
  ]);
  assert.equal(server.to("POST", `${API}/files/uploads/0b6f/register`).length, 1);
  assert.deepEqual(info, INFO);
});

test("download returns the kept bytes and sends no token to the signed URL", async () => {
  const server = canned();
  assert.deepEqual(await (await connect(server)).files.download("reports/q3.pdf"), DATA);
  const [issue] = server.to("GET", `${API}/files/download`);
  assert.equal(issue.url.searchParams.get("path"), "reports/q3.pdf");
  const [signed] = server.to("GET", "/stair-local/acme/obj-7");
  assert.equal(signed.headers.has("authorization"), false);
});

test("list and delete", async () => {
  const page = { entries: [{ type: "folder", path: "reports/2026/" }, { ...FILE, type: "file" }], next_cursor: "c2" };
  const server = canned().add("GET", `${API}/files`, json(200, page)).add("DELETE", `${API}/files`, json(200, {}));
  const client = await connect(server);

  const listing = await client.files.list("reports/", { cursor: "c1", limit: 2 });
  assert.deepEqual(listing, { files: [INFO], folders: ["reports/2026/"], nextCursor: "c2" });
  assert.deepEqual(Object.fromEntries(server.to("GET", `${API}/files`)[0].url.searchParams), {
    prefix: "reports/",
    cursor: "c1",
    limit: "2",
  });

  assert.equal(await client.files.delete("reports/q3.pdf"), undefined);
  assert.equal(server.to("DELETE", `${API}/files`)[0].url.searchParams.get("path"), "reports/q3.pdf");
});

test("a server without files throws feature_missing before any file request", async () => {
  const server = canned().add("GET", `${API}/whoami`, json(200, { ...WHOAMI, server: { ...SERVER, features: [] } }));
  const client = await connect(server);
  await assert.rejects(client.files.upload("a", DATA), (error: unknown) => {
    assert.ok(error instanceof InvalidRequestError);
    assert.equal(error.code, "feature_missing");
    return true;
  });
  assert.deepEqual(
    server.sent.map((sent) => sent.url.pathname),
    [`${API}/whoami`],
  );
});
