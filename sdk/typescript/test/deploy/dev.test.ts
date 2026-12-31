// SPDX-License-Identifier: Apache-2.0
// `stair dev` against fakes (V46, PD22): the admin token gate, the first run's setup with
// `production: false`, the `"dev"` merge, a refusal that keeps watching, and the four answers of
// the creator's project list (P17.4 V32). Then the loop (P19.5 V7, V8, V9): no compile before the
// folder is quiet, no apply of an old compile, and the pauses of a retry.

import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, writeFileSync, mkdirSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { dev as runDev, fault } from "../../src/deploy/dev.ts";
import type { AdminDeps } from "../../src/deploy/init.ts";
import { ConflictError, InvalidRequestError, RetryableError, TransportError } from "../../src/errors.ts";

const ORDERS = { kind: "operational", key: ["id"], columns: [{ name: "id", type: "bigint", nullable: false }] };

/** The end of a script: `dev` on a named server ends only with its process. */
class Ended extends Error {}

/** `dev`, and 0 when it was still watching at the end of the script. */
async function dev(...args: Parameters<typeof runDev>): Promise<number> {
  try {
    return await runDev(...args);
  } catch (error) {
    if (error instanceof Ended) return 0;
    throw error;
  }
}

interface Script {
  production?: boolean;
  /** Saves, one after each round. */
  changes?: number;
  /** The answer of each scan, in place of `changes`. */
  scans?: string;
  readError?: (call: number) => Error | undefined;
  compileError?: (call: number) => Error | undefined;
  applyError?: (call: number) => Error | undefined;
  devOrg?: string;
  /** The answer of `GET /v1/instance`; default: not a single-org server. */
  instance?: () => Response;
  plan?: object[];
  /** Replaces the project list reply of the given call. */
  list?: (call: number, search: string) => Response | undefined;
}

function harness(script: Script = {}) {
  const dir = mkdtempSync(join(tmpdir(), "stair-dev-"));
  writeFileSync(join(dir, "stair.json"), JSON.stringify({ app: "shop" }));
  if (script.devOrg !== undefined) {
    mkdirSync(join(dir, ".stair"));
    writeFileSync(join(dir, ".stair", "dev.json"), JSON.stringify({ org: script.devOrg }));
  }
  const log: string[] = [];
  const applied: string[] = [];
  /** When each compile began, on the fake clock. */
  const compiles: number[] = [];
  let clock = 0;
  let version = 0;
  /** What the scans of `changes` have seen: a round settles on two equal scans, then the next slept scan waits for a save. */
  let quiet = 0;
  let slept = false;
  let reads = 0;
  let applies = 0;
  let lists = 0;
  const fetch = async (url: string | URL | Request, init: RequestInit = {}) => {
    const { pathname, search } = new URL(String(url));
    const path = `${pathname}${search}`;
    const match = new Headers(init.headers).get("if-none-match");
    log.push(`${init.method ?? "GET"} ${path}${match === null ? "" : ` if-none-match ${match}`}${init.body === undefined ? "" : ` ${String(init.body)}`}`);
    if (pathname === "/v1/instance") return script.instance?.() ?? Response.json({});
    if (pathname === "/v1/orgs") {
      const listed = script.list?.(lists++, search);
      if (listed !== undefined) return listed;
      return Response.json({ orgs: [{ org_id: "dev-1", name: "shop-dev", app: "shop", production: script.production ?? false }] });
    }
    if (path.endsWith("/whoami")) return Response.json({ principal: "user:ana", groups: [] });
    if (path.endsWith("/service-tokens")) return Response.json({ id: "s1", token: "stair-svc.dev-secret" }, { status: 201 });
    return Response.json({});
  };
  const deps = {
    fetch: fetch as typeof globalThis.fetch,
    async createOrg(options: { name: string }) {
      log.push(`create ${options.name}`);
      return "dev-1";
    },
    async compile() {
      log.push("compile");
      compiles.push(clock);
      const error = script.compileError?.(compiles.length - 1);
      if (error) throw error;
      return { parts: { tables: { orders: ORDERS }, functions: [], schedules: [], materializedViews: [], pipelines: [], retired: [], problems: [] }, problems: [] };
    },
    async config(options: { org?: string; token: string }) {
      log.push(`config ${options.org} ${options.token}`);
      return {
        async read() {
          const error = script.readError?.(reads++);
          if (error) throw error;
          return { document: "", revision: "r1" };
        },
        async state() {
          return [
            { kind: "table", name: "orders", state: "live", detail: "", table_id: "t-orders" },
            { kind: "table", name: "legacy", state: "live", detail: "", table_id: "t-legacy" },
          ];
        },
        async plan(document: string) {
          log.push("plan");
          return { revision: "r1", changes: script.plan ?? [{ kind: "table", name: "legacy", action: "retire", detail: "loses 3 rows" }] };
        },
        async apply(document: string) {
          log.push("apply");
          applied.push(document);
          const error = script.applyError?.(applies++);
          if (error) throw error;
          return { revision: "r2" };
        },
      };
    },
    async spawn() {
      log.push("spawn");
      return 0;
    },
    async sleep(ms: number) {
      clock += ms;
      slept = true;
    },
    now: () => clock,
    async scan() {
      if (script.scans !== undefined) {
        const scans = script.scans.split(" ");
        if (version === scans.length) throw new Ended();
        log.push(`scan ${scans[version]}`);
        return scans[version++];
      }
      if (slept && quiet === 2) {
        if (version === (script.changes ?? 0)) throw new Ended();
        version += 1;
        quiet = 0;
        return String(version);
      }
      if (quiet < 2) quiet += 1;
      slept = false;
      return String(version);
    },
  } as unknown as AdminDeps;
  const out: string[] = [];
  const io = {
    out: (l: string) => {
      out.push(l);
      log.push(`out ${l}`);
    },
    err: (l: string) => out.push(l),
  };
  return { dir, log, applied, compiles, deps, io, out };
}

const ENV = { STAIR_URL: "http://stair.test", STAIR_ADMIN_TOKEN: "admin-secret" };

test("without STAIR_ADMIN_TOKEN dev exits 2 and sends no request", async () => {
  const h = harness();
  assert.equal(await dev({ dir: h.dir, env: { STAIR_URL: "http://stair.test" }, io: h.io }, h.deps), 2);
  assert.deepEqual(h.log, []);
});

test("a first run creates its org with production false and the runtime principal, then applies with the dev merge", async () => {
  const h = harness({ changes: 1 });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.ok(h.log.includes("create shop-dev"));
  assert.ok(h.log.includes(`PUT /v1/orgs/dev-1/app ${JSON.stringify({ app: "shop", production: false, runtime: "service:shop-runtime" })}`));
  assert.ok(!h.log.some((l) => l.includes("deploy-keys")));
  assert.deepEqual(JSON.parse(readFileSync(join(h.dir, ".stair", "dev.json"), "utf8")), { org: "dev-1" });
  assert.equal(h.out.filter((l) => l === "STAIR_ORG=dev-1").length, 1);
  assert.equal(h.out.filter((l) => l === "STAIR_TOKEN=stair-svc.dev-secret").length, 1);
  assert.ok(!readFileSync(join(h.dir, ".stair", "dev.json"), "utf8").includes("secret"));
  assert.equal(h.applied.length, 2);
  assert.deepEqual(JSON.parse(h.applied[0]).retire, [{ label: "legacy", table_id: "t-legacy" }]);
  assert.ok(!h.log.includes("spawn"));
});

test("an org marked production is refused before any apply", async () => {
  const h = harness({ devOrg: "dev-1", production: true });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 1);
  assert.ok(!h.log.includes("apply"));
  assert.ok(!h.log.some((l) => l.startsWith("create")));
  assert.ok(h.out.some((l) => l.includes("marked production")));
});

test("a 409 apply_blocked prints the server's detail and the watch goes on", async () => {
  const h = harness({
    devOrg: "dev-1",
    changes: 2,
    applyError: (call) => (call === 0 ? new ConflictError("table legacy has rows", { code: "apply_blocked", status: 409 }) : undefined),
  });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.equal(h.applied.length, 3);
  assert.ok(h.out.some((l) => l.includes("table legacy has rows")));
  assert.equal(existsSync(join(h.dir, ".stair", "dev.json")), true);
});

test("dev asks for the caller's own projects", async () => {
  const h = harness({ devOrg: "dev-1" });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.log.filter((l) => l.startsWith("GET /v1/orgs")), ["GET /v1/orgs?creator=me"]);
  assert.equal(h.applied.length, 1);
});

test("an org absent from the list exits 1 and applies nothing", async () => {
  const h = harness({ devOrg: "dev-1", changes: 1, list: () => Response.json({ orgs: [{ org_id: "other" }], unavailable: ["another"] }) });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 1);
  assert.ok(!h.log.includes("compile") && !h.log.includes("apply"));
  assert.ok(h.out.some((l) => l.includes("not among the projects you created")));
});

test("an unavailable org applies nothing, keeps watching, and applies once it answers", async () => {
  const h = harness({
    devOrg: "dev-1",
    changes: 1,
    list: (call) => (call === 0 ? Response.json({ orgs: [], unavailable: ["dev-1"] }) : undefined),
  });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.equal(h.applied.length, 1);
  assert.equal(h.log.filter((l) => l === "compile").length, 1);
  assert.equal(h.out.filter((l) => l.startsWith("not applied:")).length, 1);
});

test("a refused list exits 1 with the server's message and does not try the list of every org", async () => {
  const h = harness({
    devOrg: "dev-1",
    changes: 1,
    list: () => Response.json({ code: "forbidden", message: "this credential has no project list" }, { status: 403 }),
  });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 1);
  assert.ok(!h.log.includes("apply"));
  assert.deepEqual(h.log.filter((l) => l.startsWith("GET /v1/orgs")), ["GET /v1/orgs?creator=me"]);
  assert.ok(h.out.includes("GET /v1/orgs?creator=me: 403 this credential has no project list"));
});

test("each row is on screen with its detail before the apply, and dev never asks", async () => {
  const h = harness({ devOrg: "dev-1" });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  const from = h.log.indexOf("plan");
  assert.deepEqual(h.log.slice(from), ["plan", "out retire table legacy: loses 3 rows", "apply", "out applied: retire table legacy"]);
});

test("a dropped from is printed as the server words it, and then applied", async () => {
  const detail = "loses 12 edits; the table then declares: customer_id bigint; it gets a lake copy and cannot gain `from` again";
  const h = harness({ devOrg: "dev-1", plan: [{ kind: "synced_table", name: "customer_score", action: "retire", detail }] });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  const from = h.log.indexOf("plan");
  assert.deepEqual(h.log.slice(from), ["plan", `out retire synced_table customer_score: ${detail}`, "apply", "out applied: retire synced_table customer_score"]);
});

/** A single-org server that holds `org`, or none yet. */
const holds = (org: string | null) => () => Response.json({ single_org: true, org });
/** The list of every org on a single-org server: its one org, whose record has no creator. */
const only = (production = false) => () => Response.json({ orgs: [{ org_id: "shop-dev", name: "shop-dev", production }] });

test("so11: on a single-org server with no org, a first run applies the first document as shop-dev and goes on", async () => {
  const h = harness({ instance: holds(null), list: only() });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.ok(!h.log.some((l) => l.startsWith("create")));
  assert.deepEqual(h.log.slice(0, 2), ["GET /v1/instance", "PUT /v1/orgs/shop-dev/config if-none-match * {}"]);
  assert.ok(h.log.includes(`PUT /v1/orgs/shop-dev/app ${JSON.stringify({ app: "shop", production: false, runtime: "service:shop-runtime" })}`));
  assert.deepEqual(h.log.filter((l) => l.startsWith("GET /v1/orgs?") || l === "GET /v1/orgs"), ["GET /v1/orgs"]);
  assert.deepEqual(JSON.parse(readFileSync(join(h.dir, ".stair", "dev.json"), "utf8")), { org: "shop-dev" });
  assert.equal(h.applied.length, 1);
});

test("so11: a single-org server that holds another org stops dev with the instance_bound hint", async () => {
  for (const devOrg of [undefined, "dev-1"]) {
    const h = harness({ devOrg, instance: holds("shop") });
    assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 1);
    assert.deepEqual(h.log, ["GET /v1/instance"]);
    assert.ok(h.out.includes("instance_bound: This installation serves org `shop`. Running more orgs needs stair Enterprise."), h.out.join("\n"));
  }
});

test("so11: a held shop-dev is set up, not made again; one marked production is left alone", async () => {
  const taken = harness({ instance: holds("shop-dev"), list: only() });
  assert.equal(await dev({ dir: taken.dir, env: ENV, io: taken.io }, taken.deps), 0);
  assert.ok(!taken.log.some((l) => l.startsWith("create") || l.includes("/config if-none-match")));
  assert.equal(taken.applied.length, 1);

  const live = harness({ instance: holds("shop-dev"), list: only(true) });
  assert.equal(await dev({ dir: live.dir, env: ENV, io: live.io }, live.deps), 1);
  assert.deepEqual(live.log, ["GET /v1/instance", "GET /v1/orgs"]);
  assert.ok(live.out.some((l) => l.includes("marked production")));
  assert.equal(existsSync(join(live.dir, ".stair", "dev.json")), false);
});

test("so11: a caller refused the list of every org is asked for its own projects", async () => {
  const h = harness({
    devOrg: "dev-1",
    instance: holds("dev-1"),
    list: (_, search) => (search === "" ? Response.json({ code: "forbidden", message: "not a superadmin" }, { status: 403 }) : undefined),
  });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(h.log.filter((l) => l.startsWith("GET /v1/orgs")), ["GET /v1/orgs", "GET /v1/orgs?creator=me"]);
  assert.equal(h.applied.length, 1);
});

/** The compiles and applies, each after the scans it followed. */
const steps = (log: readonly string[]) => log.filter((l) => l.startsWith("scan ") || l === "compile" || l === "apply").map((l) => l.replace("scan ", ""));

test("a round waits until two scans are equal, and looks once more before the apply", async () => {
  const h = harness({ devOrg: "dev-1", scans: "a b b b" });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(steps(h.log), ["a", "b", "b", "compile", "b", "apply"]);
});

test("a save and a second change during it give one compile, after the folder is quiet", async () => {
  // The first round, the wait, a change, one more, then quiet.
  const h = harness({ devOrg: "dev-1", scans: "a a a a b c c c" });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(steps(h.log), ["a", "a", "compile", "a", "apply", "a", "b", "c", "c", "compile", "c", "apply"]);
});

test("a change during the pause of a retry waits for a quiet folder too", async () => {
  const h = harness({ devOrg: "dev-1", scans: "a a a b c d d d", readError: (call) => (call === 0 ? new RetryableError("busy", { code: "unavailable", status: 503 }) : undefined) });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(steps(h.log), ["a", "a", "compile", "a", "b", "c", "d", "d", "compile", "d", "apply"]);
});

test("a change during the compile applies nothing and starts the round again", async () => {
  const h = harness({ devOrg: "dev-1", scans: "a a b b b b b" });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(steps(h.log), ["a", "a", "compile", "b", "b", "b", "b", "compile", "b", "apply"]);
});

const gone = () => new TransportError("no reply", { code: "transport", outcomeUnknown: false });
/** The time from the end of each compile's round to the next round, without the 300 ms that it settles for. */
const pauses = (compiles: readonly number[]) => compiles.slice(1).map((at, i) => at - compiles[i] - 300);

test("no answer pauses 1, 2, 4 and at most 30 seconds; a good round sets it back", async () => {
  const quiet = Array.from({ length: 400 }, () => "a").join(" ");
  const h = harness({ devOrg: "dev-1", scans: quiet, readError: gone });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(pauses(h.compiles).slice(0, 7), [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]);
  assert.ok(h.out.includes("not applied: no reply"));
});

test("a save ends the pause and sets it back to one second", async () => {
  // Two scans, then the pauses: 4 scans for 1 s, 7 for 2 s; the save comes in the third pause.
  const scans = ["a a", "a a a a", "a a", "a a a a a a a", "a a", "a b", "b b", "b b b b", "b b"].join(" ");
  const h = harness({ devOrg: "dev-1", scans, readError: gone });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.deepEqual(pauses(h.compiles), [1_000, 2_000, 600, 1_000]);
});

test("a good round sets the pause back to one second", async () => {
  // Two pauses, a good round, a save, then no answer again.
  const scans = ["a a", "a a a a", "a a", "a a a a a a a", "a a a", "b b b", "b b b b", "b b"].join(" ");
  const h = harness({ devOrg: "dev-1", scans, readError: (call) => (call === 2 ? undefined : gone()) });
  assert.equal(await dev({ dir: h.dir, env: ENV, io: h.io }, h.deps), 0);
  assert.equal(h.applied.length, 1);
  assert.equal(pauses(h.compiles).at(-1), 1_000);
});

test("a refusal and a failed compile wait for a save", async () => {
  const quiet = Array.from({ length: 50 }, () => "a").join(" ");
  const refused = harness({ devOrg: "dev-1", scans: quiet, readError: () => new InvalidRequestError("bad column", { code: "invalid", status: 422 }) });
  assert.equal(await dev({ dir: refused.dir, env: ENV, io: refused.io }, refused.deps), 0);
  assert.equal(refused.compiles.length, 1);
  const broken = harness({ devOrg: "dev-1", scans: `${quiet} b b b b`, compileError: (call) => (call === 0 ? new Error("compile failed: x") : undefined) });
  assert.equal(await dev({ dir: broken.dir, env: ENV, io: broken.io }, broken.deps), 0);
  assert.equal(broken.compiles.length, 2);
  assert.equal(broken.applied.length, 1);
});

test("fault asks for an edit on a 4xx, and for another try on the rest", () => {
  assert.equal(fault(new InvalidRequestError("x", { code: "invalid", status: 422 })), "fix");
  assert.equal(fault(new ConflictError("x", { code: "apply_blocked", status: 409 })), "fix");
  assert.equal(fault(new ConflictError("x", { code: "apply_partial", status: 409 })), "retry");
  assert.equal(fault(new ConflictError("x", { code: "revision_stale", status: 412 })), "retry");
  assert.equal(fault(new RetryableError("x", { code: "unavailable", status: 503 })), "retry");
  assert.equal(fault(gone()), "retry");
  assert.equal(fault(new Error("x")), "retry");
});
