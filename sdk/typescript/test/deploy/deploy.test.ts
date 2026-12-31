// SPDX-License-Identifier: Apache-2.0
// `stair deploy` against fakes (V43, V44, PD10, PD24): the order of steps, the key kept out of
// the build, the 412 and 409 paths, the per-kind wait, and the build that applies nothing.

import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { main } from "../../src/deploy/cli.ts";
import { type ConfigApi, type Deps, deploy, plan } from "../../src/deploy/deploy.ts";
import { ConflictError, RetryableError } from "../../src/errors.ts";

const dir = mkdtempSync(join(tmpdir(), "stair-deploy-"));
writeFileSync(join(dir, "stair.json"), JSON.stringify({ app: "shop", folder: "stair", org: "acme" }));

const ORDERS = { kind: "operational", key: ["id"], columns: [{ name: "id", type: "bigint", nullable: false }] };
const PARTS = { tables: { orders: ORDERS }, functions: [], schedules: [], materializedViews: [], pipelines: [], retired: [], problems: [] };

type Row = { kind: string; name: string; action: string; detail: string };
const CREATE_ROWS: Row[] = [
  { kind: "table", name: "orders", action: "create", detail: "" },
  { kind: "function", name: "open_orders_for", action: "create", detail: "" },
  { kind: "schedule", name: "sweep_daily", action: "create", detail: "" },
  { kind: "pipeline", name: "totals", action: "change", detail: "views" },
  { kind: "materialized-view", name: "totals_by_day", action: "create", detail: "" },
];
const LIVE = [
  { kind: "table", name: "orders", state: "live", detail: "", table_id: "t1" },
  { kind: "function", name: "open_orders_for", state: "live", detail: "" },
  { kind: "schedule", name: "sweep_daily", state: "live", detail: "" },
  { kind: "pipeline", name: "totals", state: "live", detail: "" },
];

interface Script {
  plans?: Row[][];
  apply?: (call: number, document: string, ifMatch: string) => void;
  states?: object[][];
  planError?: Error;
  build?: number;
  problems?: object[];
  parts?: object;
  stored?: { document: string; revision: string };
}

function harness(script: Script = {}) {
  const log: string[] = [];
  const env: { spawned?: Record<string, string | undefined> } = {};
  let plans = 0;
  let applies = 0;
  let states = 0;
  let clock = 0;
  const api: ConfigApi = {
    async read() {
      log.push("read");
      return script.stored ?? { document: "", revision: `rev${plans}` };
    },
    async state() {
      log.push("state");
      const list = script.states ?? [[], LIVE];
      return (list[Math.min(states++, list.length - 1)] ?? []) as never;
    },
    async plan(document, ifMatch) {
      log.push(`plan ${ifMatch}`);
      if (script.planError) throw script.planError;
      const list = script.plans ?? [CREATE_ROWS];
      return { revision: ifMatch, changes: list[Math.min(plans++, list.length - 1)] };
    },
    async apply(document, ifMatch) {
      log.push(`apply ${ifMatch}`);
      script.apply?.(applies++, document, ifMatch);
      return { revision: "new" };
    },
  };
  const deps: Deps = {
    async compile() {
      log.push("compile");
      return { parts: (script.parts ?? PARTS) as never, problems: (script.problems ?? []) as never };
    },
    async config(options) {
      log.push(`config ${options.org} ${options.token}`);
      return api;
    },
    async spawn(cmd, childEnv) {
      log.push(`spawn ${cmd}`);
      env.spawned = { ...childEnv };
      return script.build ?? 0;
    },
    async sleep(ms) {
      clock += ms;
    },
    now: () => clock,
  };
  const out: string[] = [];
  const io = { out: (l: string) => out.push(l), err: (l: string) => out.push(l) };
  return { log, env, deps, io, out };
}

const KEYED = { STAIR_DEPLOY_KEY: "stair-deploy.secret", STAIR_URL: "http://stair.test", PATH: "/bin" };

test("a deploy reads, merges, plans, builds without the key, applies, then waits", async () => {
  const h = harness();
  const code = await deploy({ dir, cmd: "npm run build", env: KEYED, io: h.io }, h.deps);
  assert.equal(code, 0);
  assert.deepEqual(h.log, ["compile", "config acme stair-deploy.secret", "read", "state", "plan rev0", "spawn npm run build", "apply rev0", "state"]);
  assert.equal(h.env.spawned?.STAIR_DEPLOY_KEY, undefined);
  assert.equal(h.env.spawned?.PATH, "/bin");
  assert.ok(h.out.includes("deployed; totals_by_day gets its rows at the first run of its pipeline"));
});

test("a failed build sends no apply and exits with the build's code", async () => {
  const h = harness({ build: 3 });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 3);
  assert.ok(!h.log.some((l) => l.startsWith("apply")));
});

test("a 412 reads, merges and plans once more; the same rows apply", async () => {
  const h = harness({
    apply: (call) => {
      if (call === 0) throw new ConflictError("stale", { code: "revision_stale", details: "rev1" });
    },
  });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 0);
  assert.deepEqual(h.log.slice(0, 11), [
    "compile", "config acme stair-deploy.secret", "read", "state", "plan rev0", "spawn make", "apply rev0", "read", "state", "plan rev1", "apply rev1",
  ]);
});

test("a 412 whose new plan differs exits 1 without a second apply", async () => {
  const h = harness({
    plans: [CREATE_ROWS, [...CREATE_ROWS, { kind: "table", name: "extra", action: "create", detail: "" }]],
    apply: () => {
      throw new ConflictError("stale", { code: "revision_stale" });
    },
  });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.equal(h.log.filter((l) => l.startsWith("apply")).length, 1);
});

test("a 409 apply_partial resends once with If-Match at the document's own revision", async () => {
  let resent = "";
  let document = "";
  const h = harness({
    apply: (call, doc, ifMatch) => {
      if (call === 0) {
        document = doc;
        throw new RetryableError("partial", { code: "apply_partial" });
      }
      resent = ifMatch;
    },
  });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(resent, `sha256:${createHash("sha256").update(Buffer.from(document, "utf8")).digest("hex")}`);
});

test("a second apply_partial exits 1", async () => {
  const h = harness({
    apply: () => {
      throw new RetryableError("partial", { code: "apply_partial" });
    },
  });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.equal(h.log.filter((l) => l.startsWith("apply")).length, 2);
});

test("a 409 apply_blocked from plan exits 1 before the build", async () => {
  const h = harness({ planError: new ConflictError("table old is live", { code: "apply_blocked" }) });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(!h.log.some((l) => l.startsWith("spawn")));
  assert.ok(h.out.some((l) => l.includes("table old is live")));
});

test("a refused plan row exits 1 before the build", async () => {
  const h = harness({ plans: [[{ kind: "table", name: "orders", action: "refused", detail: "an org admin applies this change" }]] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(!h.log.some((l) => l.startsWith("spawn")));
});

test("the wait polls until every awaited row is live and never waits on a view", async () => {
  const pending = LIVE.map((r) => ({ ...r, state: "pending" }));
  const h = harness({ states: [[], pending, pending, LIVE] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(h.log.filter((l) => l === "state").length, 4);
});

test("a failed row exits 1", async () => {
  const failed = [{ kind: "table", name: "orders", state: "failed", detail: "boom", table_id: "t1" }];
  const h = harness({ states: [[], failed] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(h.out.some((l) => l.includes("table orders failed: boom")));
});

test("a retired row ends the wait at once", async () => {
  const retired = [{ kind: "table", name: "orders", state: "retired", detail: "removed elsewhere", table_id: "t1" }];
  const h = harness({ states: [[], retired] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.equal(h.log.filter((l) => l === "state").length, 2);
  assert.ok(h.out.includes("table orders retired: removed elsewhere"));
});

test("the wait counts an unknown row as pending", async () => {
  const unread = [...LIVE.slice(1), { kind: "table", name: "", state: "unknown", detail: "no answer" }];
  const h = harness({ states: [[], unread, LIVE] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(h.log.filter((l) => l === "state").length, 3);
  const g = harness({ states: [[], unread] });
  assert.equal(await deploy({ dir, cmd: "make", waitSeconds: 2, env: KEYED, io: g.io }, g.deps), 1);
  assert.ok(g.out.includes("still pending after 2s: table orders"));
});

test("the wait exits 1 at --wait on the manual clock, naming what is pending", async () => {
  const pending = LIVE.map((r) => ({ ...r, state: "pending" }));
  const h = harness({ states: [[], pending] });
  assert.equal(await deploy({ dir, cmd: "make", waitSeconds: 10, env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(h.out.some((l) => l.startsWith("still pending after 10s") && l.includes("schedule sweep_daily, pipeline totals")));
  assert.equal(h.log.filter((l) => l === "state").length, 1 + 6);
});

test("without the key: no request, the build runs without it, not applied, the build's code", async () => {
  const h = harness({ build: 4 });
  assert.equal(await deploy({ dir, cmd: "make", env: { PATH: "/bin" }, io: h.io }, h.deps), 4);
  assert.deepEqual(h.log, ["compile", "spawn make"]);
  assert.ok(h.out.some((l) => l.startsWith("not applied: STAIR_DEPLOY_KEY is not set")));
});

test("with the key in a Vercel preview: no request, the key removed, not applied", async () => {
  const h = harness({ build: 0 });
  const env = { ...KEYED, VERCEL_ENV: "preview" };
  assert.equal(await deploy({ dir, cmd: "make", env, io: h.io }, h.deps), 0);
  assert.deepEqual(h.log, ["compile", "spawn make"]);
  assert.equal(h.env.spawned?.STAIR_DEPLOY_KEY, undefined);
  const line = h.out.find((l) => l.startsWith("not applied:")) ?? "";
  assert.ok(line.includes("VERCEL_ENV=preview") && line.includes("scope STAIR_DEPLOY_KEY to production builds"), line);
});

test("a compile error exits 1 before the build", async () => {
  const h = harness({ problems: [{ level: "error", file: "stair/a.ts", line: 3, export: "x", rule: "bad" }] });
  assert.equal(await deploy({ dir, cmd: "make", env: { PATH: "/bin" }, io: h.io }, h.deps), 1);
  assert.deepEqual(h.log, ["compile"]);
  assert.ok(h.out.includes("stair/a.ts:3 x: bad"));
});

test("the bin exits 2 on an unknown verb or flag", async () => {
  const h = harness();
  assert.equal(await main(["launch"], {}, h.io, h.deps), 2);
  assert.equal(await main(["deploy", "--bogus"], {}, h.io, h.deps), 2);
  assert.deepEqual(h.log, []);
});

const FN_GONE: Row[] = [
  { kind: "function", name: "old_fn", action: "retire", detail: "" },
  { kind: "function", name: "kept_fn", action: "change", detail: "body" },
  { kind: "grant", name: "service:reports", action: "retire", detail: "function old_fn" },
  { kind: "grant", name: "service:other", action: "retire", detail: "function kept_fn" },
];
const built = (log: string[]) => log.some((l) => l.startsWith("spawn") || l.startsWith("apply"));

test("a removed function without the flag exits 1, names it and its principal, builds and applies nothing", async () => {
  const h = harness({ plans: [FN_GONE] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(!built(h.log));
  assert.ok(h.out.includes("removal function old_fn"));
  assert.ok(h.out.some((l) => l.includes("service:reports") && l.includes("function old_fn")));
  assert.ok(h.out.some((l) => l.includes("--confirm-destructive")));
});

test("the changed function's principal is not named in the removal message", async () => {
  const h = harness({ plans: [FN_GONE] });
  await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps);
  assert.ok(!h.out.some((l) => l.includes("loses") && l.includes("service:other")));
});

test("a removed function with the flag builds and applies", async () => {
  const h = harness({ plans: [FN_GONE] });
  assert.equal(await deploy({ dir, cmd: "make", confirmDestructive: true, env: KEYED, io: h.io }, h.deps), 0);
  assert.ok(h.log.includes("spawn make") && h.log.includes("apply rev0"));
});

for (const kind of ["function", "schedule", "materialized-view"]) {
  test(`a removed ${kind} applies nothing without the flag, and once with it`, async () => {
    const plans = [[{ kind, name: "totals", action: "retire", detail: "" }]];
    const h = harness({ plans });
    assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
    assert.ok(!built(h.log));
    assert.ok(h.out.includes(`removal ${kind} totals`));
    const g = harness({ plans });
    assert.equal(await deploy({ dir, cmd: "make", confirmDestructive: true, env: KEYED, io: g.io }, g.deps), 0);
    assert.equal(g.log.filter((l) => l.startsWith("apply")).length, 1);
  });
}

test("a schedule and a changed pipeline hold the wait until they are live", async () => {
  const changes = CREATE_ROWS.filter((r) => r.kind === "schedule" || r.kind === "pipeline");
  const rows = (schedule: string, pipeline: string) => [
    { kind: "schedule", name: "sweep_daily", state: schedule, detail: "" },
    { kind: "pipeline", name: "totals", state: pipeline, detail: "" },
  ];
  const h = harness({ plans: [changes], states: [[], rows("applying", "applying"), rows("live", "applying"), rows("live", "live")] });
  assert.equal(await deploy({ dir, env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(h.log.filter((l) => l === "state").length, 4);
  assert.ok(h.out.includes("deployed"));
});

test("a created view alone does not hold the wait", async () => {
  const h = harness({ plans: [CREATE_ROWS.filter((r) => r.kind === "materialized-view")], states: [[]] });
  assert.equal(await deploy({ dir, env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(h.log.filter((l) => l === "state").length, 1);
});

test("a changed function, a retired table and a retired pipeline do not stop", async () => {
  const rows: Row[] = [
    { kind: "function", name: "kept_fn", action: "change", detail: "body" },
    { kind: "grant", name: "service:other", action: "retire", detail: "function kept_fn" },
    { kind: "table", name: "old", action: "retire", detail: "" },
    { kind: "pipeline", name: "totals", action: "retire", detail: "" },
  ];
  const h = harness({ plans: [rows], states: [[], []] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 0);
});

test("plan prints the rows, exits 0, and runs no build, apply or wait", async () => {
  const h = harness();
  assert.equal(await plan({ dir, env: KEYED, io: h.io }, h.deps), 0);
  assert.deepEqual(h.log, ["compile", "config acme stair-deploy.secret", "read", "state", "plan rev0"]);
  assert.ok(h.out.includes("create table orders"));
});

test("plan exits 1 on a removal, 0 with the flag", async () => {
  const h = harness({ plans: [FN_GONE] });
  assert.equal(await plan({ dir, env: KEYED, io: h.io }, h.deps), 1);
  assert.equal(await plan({ dir, confirmDestructive: true, env: KEYED, io: h.io }, h.deps), 0);
  assert.ok(!built(h.log));
});

test("plan exits 2 without the key and 1 on an unconsented index with no plan request", async () => {
  const h = harness();
  assert.equal(await plan({ dir, env: { PATH: "/bin" }, io: h.io }, h.deps), 2);
  assert.deepEqual(h.log, ["compile"]);
  const withIndex = { ...ORDERS, indexes: [{ columns: ["id"] }] };
  const g = harness({
    parts: { ...PARTS, tables: { orders: withIndex } },
    stored: { document: JSON.stringify({ tables: { orders: ORDERS } }), revision: "r1" },
    states: [[{ kind: "table", name: "orders", state: "live", detail: "", table_id: "t1" }]],
  });
  assert.equal(await plan({ dir, env: KEYED, io: g.io }, g.deps), 1);
  assert.ok(!g.log.some((l) => l.startsWith("plan")));
  assert.ok(g.out.some((l) => l.includes("--allow-index-lock")));
});

test("--confirm-destructive on dev and --cmd on plan exit 2", async () => {
  const h = harness();
  assert.equal(await main(["dev", "--confirm-destructive"], {}, h.io, h.deps), 2);
  assert.equal(await main(["plan", "--cmd", "make"], {}, h.io, h.deps), 2);
  assert.deepEqual(h.log, []);
});

const ADMIN_ROW: Row = { kind: "table", name: "orders", action: "refused", detail: "table `orders` moves; an org admin applies this change" };
const hint = (out: string[]) => out.filter((l) => l.includes("--as-admin"));

test("the other rows are printed before a refusal, and nothing is applied", async () => {
  const h = harness({ plans: [[ADMIN_ROW, { kind: "function", name: "f", action: "create", detail: "why" }]] });
  assert.equal(await deploy({ dir, cmd: "make", env: KEYED, io: h.io }, h.deps), 1);
  assert.ok(!built(h.log));
  assert.deepEqual(h.out.slice(0, 2), ["create function f: why", `refused table orders: ${ADMIN_ROW.detail}`]);
});

test("only a refusal that an admin's apply passes names --as-admin, and only under a deploy key", async () => {
  const env = { ...KEYED, STAIR_ADMIN_TOKEN: "admin-secret" };
  const h = harness({ plans: [[ADMIN_ROW]] });
  assert.equal(await deploy({ dir, env, io: h.io }, h.deps), 1);
  assert.equal(hint(h.out).length, 1);
  const p = harness({ plans: [[ADMIN_ROW]] });
  assert.equal(await plan({ dir, env, io: p.io }, p.deps), 1);
  assert.equal(hint(p.out).length, 1);
  const other = harness({ plans: [[{ ...ADMIN_ROW, detail: "column `id` changes type" }]] });
  assert.equal(await deploy({ dir, env, io: other.io }, other.deps), 1);
  assert.equal(hint(other.out).length, 0);
  const admin = harness({ plans: [[ADMIN_ROW]] });
  assert.equal(await deploy({ dir, asAdmin: true, env, io: admin.io }, admin.deps), 1);
  assert.equal(hint(admin.out).length, 0);
  for (const out of [h.out, p.out, other.out, admin.out]) {
    assert.ok(!out.join("\n").includes("secret"));
  }
});

test("--as-admin prints the org, applies with the admin's token, runs no build and waits", async () => {
  const h = harness();
  const env = { ...KEYED, STAIR_ADMIN_TOKEN: "admin-secret", STAIR_ORG: "dev-1" };
  assert.equal(await main(["deploy", "--as-admin", "--dir", dir], env, h.io, h.deps as never), 0);
  assert.deepEqual(h.log, ["compile", "config acme admin-secret", "read", "state", "plan rev0", "apply rev0", "state"]);
  assert.equal(h.out[0], "applying to org acme as an org admin");
});

test("--as-admin asks for the same consent", async () => {
  const h = harness({ plans: [FN_GONE] });
  assert.equal(await deploy({ dir, asAdmin: true, env: { STAIR_ADMIN_TOKEN: "admin-secret" }, io: h.io }, h.deps), 1);
  assert.ok(!built(h.log));
});

test("--as-admin exits 2 with no request when it can't start", async () => {
  const noOrg = mkdtempSync(join(tmpdir(), "stair-no-org-"));
  writeFileSync(join(noOrg, "stair.json"), JSON.stringify({ app: "shop" }));
  const admin = { STAIR_ADMIN_TOKEN: "admin-secret", STAIR_ORG: "dev-1" };
  const cases: [string, string[], Record<string, string>][] = [
    ["STAIR_ADMIN_TOKEN is not set", ["deploy", "--as-admin", "--dir", dir], KEYED],
    [`needs "org" in stair.json`, ["deploy", "--as-admin", "--dir", noOrg], admin],
    ["Vercel preview", ["deploy", "--as-admin", "--dir", dir], { ...admin, VERCEL_ENV: "preview" }],
    ["usage:", ["deploy", "--as-admin", "--cmd", "make", "--dir", dir], admin],
    ["usage:", ["plan", "--as-admin", "--dir", dir], admin],
    ["usage:", ["dev", "--as-admin", "--dir", dir], admin],
  ];
  for (const [message, argv, env] of cases) {
    const h = harness();
    assert.equal(await main(argv, env, h.io, h.deps as never), 2, message);
    assert.ok(h.log.every((l) => l === "compile"), message);
    assert.ok(h.out.join("\n").includes(message), h.out.join("\n"));
    assert.ok(!h.out.join("\n").includes("secret"));
  }
});

test("a build sees neither credential", async () => {
  const h = harness();
  await deploy({ dir, cmd: "make", env: { ...KEYED, STAIR_ADMIN_TOKEN: "admin-secret" }, io: h.io }, h.deps);
  assert.ok(h.env.spawned !== undefined && !JSON.stringify(h.env.spawned).includes("secret"));
  assert.equal(h.env.spawned.PATH, "/bin");
});

const LOSS = "loses 12 edits, 1 deleted key and 4 saved rows; the table then declares: customer_id bigint, note text";
const FROM_GONE: Row[] = [
  { kind: "table", name: "customer_score", action: "change", detail: "columns" },
  { kind: "synced_table", name: "customer_score", action: "retire", detail: LOSS },
];

test("a dropped from prints the loss and applies nothing without the flag, for a host and for an admin", async () => {
  const env = { ...KEYED, STAIR_ADMIN_TOKEN: "admin-secret" };
  for (const asAdmin of [false, true]) {
    const h = harness({ plans: [FROM_GONE] });
    assert.equal(await deploy({ dir, asAdmin, env, io: h.io }, h.deps), 1);
    assert.ok(!built(h.log));
    const printed = h.out.filter((l) => l.includes("synced_table"));
    assert.deepEqual(printed, [`retire synced_table customer_score: ${LOSS}`, "removal synced_table customer_score"]);
    const g = harness({ plans: [FROM_GONE] });
    assert.equal(await deploy({ dir, asAdmin, confirmDestructive: true, env, io: g.io }, g.deps), 0);
    assert.equal(g.log.filter((l) => l.startsWith("apply")).length, 1);
  }
});

test("plan stops on a dropped from too", async () => {
  const h = harness({ plans: [FROM_GONE] });
  assert.equal(await plan({ dir, env: KEYED, io: h.io }, h.deps), 1);
  assert.equal(await plan({ dir, confirmDestructive: true, env: KEYED, io: h.io }, h.deps), 0);
});

test("retiring the whole synced table does not stop, and does not hide another table's dropped from", async () => {
  const retired: Row[] = [
    { kind: "table", name: "scores", action: "retire", detail: "" },
    { kind: "synced_table", name: "scores", action: "retire", detail: "" },
  ];
  const h = harness({ plans: [retired], states: [[], []] });
  assert.equal(await deploy({ dir, env: KEYED, io: h.io }, h.deps), 0);
  const g = harness({ plans: [[...retired, ...FROM_GONE]] });
  assert.equal(await deploy({ dir, env: KEYED, io: g.io }, g.deps), 1);
  assert.deepEqual(g.out.filter((l) => l.startsWith("removal")), ["removal synced_table customer_score"]);
});

test("the last line names a new synced table beside its view, and the wait follows only the table", async () => {
  const rows: Row[] = [
    { kind: "table", name: "customer_score", action: "create", detail: "" },
    { kind: "materialized-view", name: "score_view", action: "create", detail: "" },
    { kind: "synced_table", name: "customer_score", action: "create", detail: "shows the rows of view `score_view`" },
  ];
  const live = [{ kind: "table", name: "customer_score", state: "live", detail: "", table_id: "t" }];
  const h = harness({ plans: [rows], states: [[], live] });
  assert.equal(await deploy({ dir, env: KEYED, io: h.io }, h.deps), 0);
  assert.equal(h.out.at(-1), "deployed; score_view and customer_score get their rows at the first run of their pipeline");
});
