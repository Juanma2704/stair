// SPDX-License-Identifier: Apache-2.0
// The driver against a fake `fetch`: every rejection is `fault(true)` (PD9), `timeoutMs` per
// attempt with 30000 by default (PD20), sleeps through the private sleep, redirects (V31, V33).

import assert from "node:assert/strict";
import { test } from "node:test";

import { Session, type Operation } from "../src/core.js";
import { Driver } from "../src/driver.ts";
import { Client, StairError, TransportError } from "../src/index.ts";
import { loadCore } from "../src/runtime.ts";

const BASE = "http://stair.test";
const ORG = "acme";
const TOKEN = "tok-secret";
const API = `/v1/orgs/${ORG}`;
const LIMITS = { max_rows: 1000, max_body_rows: 1000, max_body_bytes: 1048576, max_in_list: 100 };
const SERVER = { version: "0.1.0", features: ["files"], limits: LIMITS };
const WHOAMI = { principal: "user:svc", superadmin: false, role: "admin", right: "writer", server: SERVER };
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

/** A core operation whose `fault` calls are kept. */
function recording(operation: Operation): { operation: Operation; faults: boolean[] } {
  const faults: boolean[] = [];
  const wrapped = {
    begin: () => operation.begin(),
    reply: (status: number, headers: [string, string][], body: Uint8Array) => operation.reply(status, headers, body),
    fault: (sent: boolean) => {
      faults.push(sent);
      return operation.fault(sent);
    },
  };
  return { operation: wrapped as unknown as Operation, faults };
}

async function whoamiOperation(): Promise<{ operation: Operation; faults: boolean[] }> {
  loadCore();
  return recording(new Session(BASE, ORG, TOKEN).whoami());
}

function driver(fetch: unknown, sleeps: number[], timeoutMs = 30_000): Driver {
  return new Driver(fetch as typeof globalThis.fetch, [], timeoutMs, async (ms) => {
    sleeps.push(ms);
  });
}

const reject = (): Promise<Response> => Promise.reject(new TypeError("fetch failed"));
const cutBody = (): Response =>
  new Response(new ReadableStream({ start: (controller) => controller.error(new Error("connection reset")) }), { status: 200 });

for (const [label, fetch] of [
  ["a rejected fetch", reject],
  ["a reply body that fails to read", async () => cutBody()],
] as const) {
  test(`${label} is fault(true) on every attempt`, async () => {
    const { operation, faults } = await whoamiOperation();
    const sleeps: number[] = [];
    await assert.rejects(driver(fetch, sleeps).run(operation, "whoami"), (error: unknown) => {
      assert.ok(error instanceof TransportError);
      assert.equal(error.outcomeUnknown, true);
      return true;
    });
    assert.deepEqual(faults, [true, true, true]);
    assert.deepEqual(sleeps, [200, 400]);
  });
}

test("a retry after a fault sends again and ends done", async () => {
  const server = new Canned().add("GET", `${API}/whoami`, () => reject(), json(200, { principal: "p", superadmin: false, role: null }));
  const { operation, faults } = await whoamiOperation();
  const sleeps: number[] = [];
  const [done, kept] = await driver(server.fetch, sleeps).run(operation, "whoami");
  assert.equal(done.kind, "whoami");
  assert.equal(kept, undefined);
  assert.deepEqual(faults, [true]);
  assert.deepEqual(sleeps, [200]);
  assert.equal(server.sent.length, 2);
});

test("timeoutMs bounds each attempt, not the whole call", async () => {
  const signals: AbortSignal[] = [];
  const hang = (_url: string, init: RequestInit): Promise<Response> => {
    const signal = init.signal as AbortSignal;
    signals.push(signal);
    return new Promise((_resolve, rejectAttempt) => signal.addEventListener("abort", () => rejectAttempt(signal.reason)));
  };
  const { operation, faults } = await whoamiOperation();
  const started = Date.now();
  await assert.rejects(driver(hang, [], 50).run(operation, "whoami"), TransportError);
  assert.equal(new Set(signals).size, 3);
  assert.ok(signals.every((signal) => signal.aborted));
  assert.deepEqual(faults, [true, true, true]);
  assert.ok(Date.now() - started >= 150);
});

test("connect bounds each attempt by 30000 ms by default", async (context) => {
  loadCore();
  context.mock.timers.enable({ apis: ["setTimeout"] });
  const signals: AbortSignal[] = [];
  const server = new Canned().add("GET", `${API}/whoami`, json(200, WHOAMI));
  const fetch = (url: string, init: RequestInit): Promise<Response> => {
    const signal = init.signal as AbortSignal;
    signals.push(signal);
    if (signals.length > 1) {
      return server.fetch(url, init);
    }
    return new Promise((_resolve, rejectAttempt) => signal.addEventListener("abort", () => rejectAttempt(signal.reason)));
  };
  const settle = () => new Promise((resolve) => setImmediate(resolve));

  const connecting = Client.connect({ url: BASE, token: TOKEN, org: ORG, fetch: fetch as typeof globalThis.fetch });
  await settle();
  context.mock.timers.tick(29_999);
  assert.equal(signals[0].aborted, false);
  context.mock.timers.tick(1);
  assert.equal(signals[0].aborted, true);
  await settle();
  context.mock.timers.tick(200);
  const client = await connecting;
  assert.equal(signals.length, 2);
  assert.equal(client.server?.version, "0.1.0");
});

test("a redirect is handed to the core and not followed", async () => {
  const server = new Canned().add("GET", `${API}/whoami`, bytes(307, null, { Location: "http://other.test/" }));
  const { operation } = await whoamiOperation();
  await assert.rejects(driver(server.fetch, []).run(operation, "whoami"), (error: unknown) => {
    assert.ok(error instanceof StairError);
    assert.equal(error.code, "unexpected_reply");
    assert.equal(error.status, 307);
    return true;
  });
  assert.equal(server.sent.length, 1);
  assert.equal(server.sent[0].redirect, "manual");
});
