// SPDX-License-Identifier: Apache-2.0
// Loads the Wasm core under Node through runtime.ts and drives one `whoami` with canned bytes.

import assert from "node:assert/strict";
import { test } from "node:test";

import { Failure, Session, functionAllowlist } from "../src/core.js";
import { loadCore } from "../src/runtime.ts";

const SERVER = {
  version: "0.1.0",
  features: ["files"],
  limits: { max_rows: 1000, max_body_rows: 1000, max_body_bytes: 1048576, max_in_list: 100 },
};

const WHOAMI = { principal: "user:svc", superadmin: false, role: "admin", right: "writer", server: SERVER };

test("loadCore can be called again once the core is loaded", () => {
  loadCore();
  loadCore();
});

test("whoami sends GET whoami with the token, then ends done with the server facts", async () => {
  loadCore();
  const session = new Session("http://stair.test", "acme", "tok-secret");
  const operation = session.whoami();

  const send = operation.begin();
  assert.equal(send.kind, "send");
  assert.equal(send.method, "GET");
  assert.equal(send.url, "http://stair.test/v1/orgs/acme/whoami");
  assert.deepEqual(send.headers, [["Authorization", "Bearer tok-secret"]]);
  assert.deepEqual(send.maskedHeaders, [["Authorization", "Bearer ***"]]);
  assert.equal(send.body, undefined);
  assert.equal(send.payload, false);
  assert.equal(send.keepBody, false);
  assert.equal(send.delayMs, 0);

  const body = new TextEncoder().encode(JSON.stringify(WHOAMI));
  const end = operation.reply(200, [["Content-Type", "application/json"]], body);
  assert.equal(end.kind, "done");
  assert.equal(end.url, undefined);
  assert.equal(end.failure, undefined);
  const done = end.done;
  assert.ok(done);
  assert.equal(done.kind, "whoami");
  assert.deepEqual(JSON.parse(done.body ?? ""), WHOAMI);
  assert.deepEqual(JSON.parse(done.server ?? ""), SERVER);
  assert.deepEqual(JSON.parse(session.server() ?? ""), SERVER);
});

test("an error reply ends fail with the failure's fields", async () => {
  loadCore();
  const operation = new Session("http://stair.test", "acme", "tok-secret").whoami();
  operation.begin();
  const error = {
    code: "unauthenticated",
    message: "The token is not valid.",
    details: null,
    hint: "Sign in again.",
    retryable: "no",
    retry_after_ms: null,
  };
  const end = operation.reply(401, [["Content-Type", "application/json"]], new TextEncoder().encode(JSON.stringify(error)));
  assert.equal(end.kind, "fail");
  assert.equal(end.done, undefined);
  const failure = end.failure;
  assert.ok(failure);
  assert.equal(failure.class, "permission_denied");
  assert.equal(failure.code, "unauthenticated");
  assert.equal(failure.message, "The token is not valid.");
  assert.equal(failure.hint, "Sign in again.");
  assert.equal(failure.retryAfterMs, undefined);
  assert.equal(failure.status, 401);
  assert.equal(failure.retryable, "no");
  assert.equal(failure.outcomeUnknown, false);
  assert.equal(failure.partial, undefined);
  assert.equal(failure.cause, undefined);
});

test("a refused session throws the core's Failure", async () => {
  loadCore();
  assert.throws(
    () => new Session("ftp://stair.test", "acme", "tok-secret"),
    (thrown: unknown) => thrown instanceof Failure && thrown.class === "invalid_request",
  );
});

// V30 (P19.3 PD7): the compiler reads the apply allowlist from stair-wire through the core.
test("functionAllowlist is sorted, holds lower and not pg_sleep", async () => {
  loadCore();
  const names = functionAllowlist();

  assert.deepEqual([...names].sort(), names);
  assert.ok(names.includes("lower"));
  assert.ok(!names.includes("pg_sleep"));
});

test("configApply sends PUT config with the quoted revision and ends done with the ETag", async () => {
  loadCore();
  const session = new Session("http://stair.test", "acme", "tok-secret");
  const document = new TextEncoder().encode('{"tables":{}}');
  const operation = session.configApply(document, "sha256:aa");

  const send = operation.begin();
  assert.equal(send.method, "PUT");
  assert.equal(send.url, "http://stair.test/v1/orgs/acme/config");
  assert.ok(send.headers.some(([name, value]) => name === "If-Match" && value === '"sha256:aa"'));

  const body = new TextEncoder().encode('{"revision":"sha256:bb"}');
  const end = operation.reply(200, [["ETag", '"sha256:bb"']], body);
  assert.equal(end.kind, "done");
  assert.equal(end.done.kind, "config");
  assert.equal(end.done.etag, "sha256:bb");
  assert.equal(end.done.body, '{"revision":"sha256:bb"}');
});
