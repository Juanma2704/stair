// SPDX-License-Identifier: Apache-2.0
// `Sources` (P14.6 ticket 6): one request per method on the forward path, the name check, and
// the error class per status.

import assert from "node:assert/strict";
import { test } from "node:test";

import { ConflictError, InvalidRequestError, RetryableError } from "../src/errors.ts";

// `sources.ts` loads `runtime.ts`, which imports the built wasm core; without it (no
// `npm run build`) these cases are skipped. Any other import error fails the file.
const unbuilt = (error: unknown): undefined => {
  const { code, message } = error as { code?: string; message?: string };
  if (code === "ERR_MODULE_NOT_FOUND" && /\/core\.js'/.test(message ?? "")) {
    return undefined;
  }
  throw error;
};
const loaded = await import("../src/sources.ts").catch(unbuilt);
const skip = loaded === undefined;

const BASE = "http://stair.test/v1/orgs/acme/sources";

function client(status = 200, body: unknown = {}, headers: Record<string, string> = {}) {
  const sent: { method: string; url: string; body?: unknown }[] = [];
  const fetch = (async (url: string, init: RequestInit) => {
    sent.push({ method: init.method ?? "GET", url, body: init.body === undefined ? undefined : JSON.parse(String(init.body)) });
    return new Response(JSON.stringify(body), { status, headers });
  }) as typeof globalThis.fetch;
  const { Sources } = loaded as typeof import("../src/sources.ts");
  return { sources: new Sources({ url: "http://stair.test/", token: "t", org: "acme", fetch }), sent };
}

const SOURCE = {
  name: "billing",
  connector: "stripe",
  settings: {},
  table: { dataset: "d", label: "l", kind: "operational" as const },
  schedule: { every_minutes: 60 },
};

test("each method sends one request to its path", { skip }, async () => {
  const { sources, sent } = client();
  await sources.connectors();
  await sources.list();
  await sources.list({ page: 2 });
  await sources.create(SOURCE);
  await sources.get("billing");
  await sources.update("billing", { schedule: { every_minutes: 5 } });
  await sources.delete("billing");
  await sources.run("billing");
  await sources.pause("billing");
  await sources.resume("billing");
  await sources.preview({ connector: "stripe", settings: {} });
  assert.deepEqual(
    sent.map(({ method, url }) => `${method} ${url.slice(BASE.length)}`),
    [
      "GET /connectors",
      "GET ",
      "GET ?page=2",
      "POST ",
      "GET /billing",
      "PATCH /billing",
      "DELETE /billing",
      "POST /billing/runs",
      "POST /billing/pause",
      "POST /billing/resume",
      "POST /previews",
    ],
  );
  assert.deepEqual(sent[3]?.body, SOURCE);
  assert.deepEqual(sent[5]?.body, { schedule: { every_minutes: 5 } });
});

test("a reserved or path-like name is refused before any request", { skip }, async () => {
  const { sources, sent } = client();
  for (const name of ["allowances", "a/b"]) {
    await assert.rejects(sources.delete(name), InvalidRequestError);
    await assert.rejects(sources.update(name, {}), InvalidRequestError);
    await assert.rejects(sources.create({ ...SOURCE, name }), InvalidRequestError);
  }
  assert.deepEqual(sent, []);
});

test("409 is a ConflictError and 504 a RetryableError", { skip }, async () => {
  const conflict = client(409, { error: { code: "source_exists", message: "taken" } });
  await assert.rejects(conflict.sources.get("billing"), (error: unknown) => {
    assert.ok(error instanceof ConflictError);
    assert.equal(error.code, "source_exists");
    assert.equal(error.status, 409);
    return true;
  });
  const timeout = client(504, { code: "upstream_timeout", message: "slow" }, { "retry-after": "3" });
  await assert.rejects(timeout.sources.run("billing"), (error: unknown) => {
    assert.ok(error instanceof RetryableError);
    assert.equal(error.retryAfterMs, 3000);
    return true;
  });
});

test("the body's retry class and delay win over the status", { skip }, async () => {
  const { sources } = client(500, { code: "busy", message: "later", retryable: "yes_with_care", retry_after_ms: 250 });
  await assert.rejects(sources.get("billing"), (error: unknown) => {
    assert.ok(error instanceof RetryableError);
    assert.equal(error.retryable, "yes_with_care");
    assert.equal(error.retryAfterMs, 250);
    return true;
  });
});
