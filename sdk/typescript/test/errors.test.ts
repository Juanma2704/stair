// SPDX-License-Identifier: Apache-2.0
// `fromFailure` and the error classes (D3, PD6, V35): one class per `ErrorClass`, camelCase
// fields, `[start, end]` ranges, `cause`.

import assert from "node:assert/strict";
import { test } from "node:test";

import type { Failure } from "../src/core.js";
import { fromFailure } from "../src/errors.ts";
import {
  Client,
  ConflictError,
  InvalidRequestError,
  NotFoundError,
  PartialWriteError,
  PermissionDeniedError,
  StairError,
  RetryableError,
  TransportError,
} from "../src/index.ts";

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

function failure(className: string, fields: Record<string, unknown> = {}): Failure {
  return {
    class: className,
    code: "some_code",
    message: "Some message.",
    details: "some details",
    hint: "some hint",
    retryable: "no",
    retryAfterMs: 1500n,
    status: 409,
    schemaRevision: 7n,
    outcomeUnknown: false,
    partial: undefined,
    cause: undefined,
    ...fields,
  } as unknown as Failure;
}

for (const [className, ErrorClass] of [
  ["not_found", NotFoundError],
  ["permission_denied", PermissionDeniedError],
  ["invalid_request", InvalidRequestError],
  ["conflict", ConflictError],
  ["retryable", RetryableError],
  ["transport", TransportError],
  ["other", StairError],
] as const) {
  test(`${className} maps to ${ErrorClass.name} with every field`, () => {
    const error = fromFailure(failure(className));
    assert.equal(Object.getPrototypeOf(error), ErrorClass.prototype);
    assert.ok(error instanceof StairError);
    assert.ok(error instanceof Error);
    assert.equal(error.name, ErrorClass.name);
    assert.equal(error.message, "Some message.");
    assert.deepEqual(
      [error.code, error.details, error.hint, error.retryable, error.retryAfterMs, error.status, error.schemaRevision],
      ["some_code", "some details", "some hint", "no", 1500, 409, 7],
    );
  });
}

test("absent fields are null", () => {
  const error = fromFailure(
    failure("other", { details: undefined, hint: undefined, retryable: undefined, retryAfterMs: undefined, status: undefined, schemaRevision: undefined }),
  );
  assert.deepEqual(
    [error.details, error.hint, error.retryable, error.retryAfterMs, error.status, error.schemaRevision],
    [null, null, null, null, null, null],
  );
});

test("TransportError carries outcomeUnknown", () => {
  const error = fromFailure(failure("transport", { outcomeUnknown: true }));
  assert.ok(error instanceof TransportError);
  assert.equal(error.outcomeUnknown, true);
});

test("PartialWriteError has [start, end] ranges, Lake rows and the cause", () => {
  const lakeRow = { index: 1, status: "outcome_unknown", retryable: "with_care" };
  const partial = {
    committed: [[0, 2]],
    failed: [[[2, 3], failure("invalid_request", { code: "invalid_record" })]],
    unknown: [[3, 4]],
    notSent: [[4, 6]],
    lakeRows: [lakeRow],
  };
  const cause = failure("transport", { outcomeUnknown: true });
  const error = fromFailure(failure("partial_write", { partial, cause }));

  assert.ok(error instanceof PartialWriteError);
  assert.deepEqual(error.committed, [[0, 2]]);
  const [[rows, rowError]] = error.failed;
  assert.deepEqual(rows, [2, 3]);
  assert.ok(rowError instanceof InvalidRequestError);
  assert.equal(rowError.code, "invalid_record");
  assert.deepEqual(error.unknown, [[3, 4]]);
  assert.deepEqual(error.notSent, [[4, 6]]);
  assert.deepEqual(error.rows, [lakeRow]);
  assert.ok(error.cause instanceof TransportError);
  assert.equal(error.cause.outcomeUnknown, true);
});

test("a two-chunk write stopped by the second chunk throws PartialWriteError", async () => {
  const server = { ...SERVER, limits: { ...LIMITS, max_body_rows: 1 } };
  const routes = canned()
    .add("GET", `${API}/whoami`, json(200, { ...WHOAMI, server }))
    .add("POST", `${API}/tables/orders`, bytes(201), error(400, "invalid_record"));
  const client = await Client.connect({ url: BASE, token: TOKEN, org: ORG, fetch: routes.fetch });

  await assert.rejects(client.table("orders").insert([{ id: 1 }, { id: 2 }]).execute(), (error: unknown) => {
    assert.ok(error instanceof PartialWriteError);
    assert.deepEqual(error.committed, [[0, 1]]);
    const [[rows, rowError]] = error.failed;
    assert.deepEqual(rows, [1, 2]);
    assert.ok(rowError instanceof InvalidRequestError);
    assert.deepEqual([rowError.code, rowError.status], ["invalid_record", 400]);
    assert.deepEqual([error.unknown, error.notSent, error.rows], [[], [], []]);
    assert.ok(error.cause instanceof InvalidRequestError);
    assert.equal(error.cause.code, "invalid_record");
    return true;
  });
});
