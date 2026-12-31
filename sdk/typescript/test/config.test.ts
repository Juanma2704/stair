// SPDX-License-Identifier: Apache-2.0
// `OrgConfig` against a fake `fetch`: no request at connect, each call's method, path and
// `If-Match`, and the error classes the CLI branches on (V31).

import assert from "node:assert/strict";
import { test } from "node:test";

import { OrgConfig } from "../src/config.ts";
import { ConflictError, PermissionDeniedError, RetryableError } from "../src/errors.ts";

const BASE = "http://stair.test";
const OPTIONS = { url: BASE, token: "stair-deploy.web.secret", org: "acme" };
const DOCUMENT = '{"tables":{}}';

interface Sent {
  method: string;
  path: string;
  headers: Headers;
  body: string | undefined;
}

function fake(...replies: Response[]): { sent: Sent[]; fetch: typeof globalThis.fetch } {
  const sent: Sent[] = [];
  const fetch = (async (input: string, init: RequestInit) => {
    const body = init.body ? new TextDecoder().decode(init.body as Uint8Array) : undefined;
    sent.push({ method: init.method ?? "GET", path: new URL(input).pathname, headers: new Headers(init.headers), body });
    const reply = replies.length > 1 ? replies.shift() : replies[0];
    return (reply as Response).clone();
  }) as typeof globalThis.fetch;
  return { sent, fetch };
}

function json(status: number, body: unknown, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json", ...headers } });
}

function failure(status: number, code: string, retryable: string, details: string | null = null): Response {
  return json(status, { code, message: `${code} message`, details, hint: "", retryable, retry_after_ms: null });
}

test("connect sends no request", async () => {
  const { sent, fetch } = fake(json(200, {}));
  await OrgConfig.connect({ ...OPTIONS, fetch });
  assert.equal(sent.length, 0);
});

test("read, plan, apply and state send the program's method and path", async () => {
  const { sent, fetch } = fake(
    new Response(DOCUMENT, { status: 200, headers: { ETag: '"sha256:aa"' } }),
    json(200, { revision: "sha256:aa", changes: [{ kind: "table", name: "orders", action: "create", detail: "" }] }),
    json(200, { declared_tables: [], tables: [] }, { ETag: '"sha256:bb"' }),
    json(200, { rows: [{ kind: "table", name: "orders", state: "live", detail: "", table_id: "t" }] }),
  );
  const config = await OrgConfig.connect({ ...OPTIONS, fetch });

  assert.deepEqual(await config.read(), { document: DOCUMENT, revision: "sha256:aa" });
  const plan = await config.plan(DOCUMENT, "sha256:aa");
  const applied = await config.apply(DOCUMENT, "sha256:aa");
  const rows = await config.state();

  assert.deepEqual(
    sent.map((s) => `${s.method} ${s.path}`),
    ["GET /v1/orgs/acme/config", "POST /v1/orgs/acme/plan", "PUT /v1/orgs/acme/config", "GET /v1/orgs/acme/state"],
  );
  assert.equal(sent[0].headers.get("if-match"), null);
  assert.equal(sent[1].headers.get("if-match"), '"sha256:aa"');
  assert.equal(sent[2].headers.get("if-match"), '"sha256:aa"');
  assert.equal(sent[1].body, DOCUMENT);
  assert.equal(sent[2].body, DOCUMENT);
  assert.equal(sent[1].headers.get("authorization"), "Bearer stair-deploy.web.secret");
  assert.equal(plan.changes[0].action, "create");
  assert.equal(applied.revision, "sha256:bb");
  assert.equal(rows[0].state, "live");
});

test("createOrg posts the name to /v1/orgs and answers the org id", async () => {
  const { sent, fetch } = fake(json(201, { org_id: "abcdefghijklmnopqrst", name: "web" }));

  const org = await OrgConfig.createOrg({ url: BASE, token: "admin", name: "web", fetch });

  assert.equal(org, "abcdefghijklmnopqrst");
  assert.equal(`${sent[0].method} ${sent[0].path}`, "POST /v1/orgs");
  assert.deepEqual(JSON.parse(sent[0].body ?? ""), { name: "web" });
});

// P17.4 V31; the test above proves the key is absent when no organization is given.
test("createOrg sends the organization when one is given", async () => {
  const { sent, fetch } = fake(json(201, { org_id: "abcdefghijklmnopqrst", name: "web" }));

  await OrgConfig.createOrg({ url: BASE, token: "admin", name: "web", organization: "org_01", fetch });

  assert.deepEqual(JSON.parse(sent[0].body ?? ""), { name: "web", organization: "org_01" });
});

test("a 403 deploy_refused is PermissionDeniedError naming the refused object", async () => {
  const message = "deploy refused: document `sinks`: a deploy key cannot change `sinks`; an org admin applies this change";
  const { fetch } = fake(json(403, { code: "deploy_refused", message, details: null, hint: "", retryable: "no", retry_after_ms: null }));
  const config = await OrgConfig.connect({ ...OPTIONS, fetch });

  await assert.rejects(config.apply(DOCUMENT, "sha256:aa"), (error: unknown) => {
    assert.ok(error instanceof PermissionDeniedError);
    assert.equal(error.code, "deploy_refused");
    assert.match(error.message, /sinks/);
    return true;
  });
});

test("a 412 revision_stale is ConflictError with the revision in details", async () => {
  const { fetch } = fake(failure(412, "revision_stale", "no", "sha256:cc"));
  const config = await OrgConfig.connect({ ...OPTIONS, fetch });

  await assert.rejects(config.apply(DOCUMENT, "sha256:aa"), (error: unknown) => {
    assert.ok(error instanceof ConflictError);
    assert.equal(error.code, "revision_stale");
    assert.equal(error.details, "sha256:cc");
    return true;
  });
});

test("a 409 apply_partial is RetryableError, sent once; a 409 apply_blocked is ConflictError", async () => {
  const partial = fake(failure(409, "apply_partial", "with_care"));
  const config = await OrgConfig.connect({ ...OPTIONS, fetch: partial.fetch });
  await assert.rejects(config.apply(DOCUMENT, "sha256:aa"), RetryableError);
  assert.equal(partial.sent.length, 1);

  const blocked = fake(failure(409, "apply_blocked", "no"));
  const other = await OrgConfig.connect({ ...OPTIONS, fetch: blocked.fetch });
  await assert.rejects(other.plan(DOCUMENT, "sha256:aa"), (error: unknown) => {
    assert.ok(error instanceof ConflictError);
    assert.equal(error.code, "apply_blocked");
    return true;
  });
});
