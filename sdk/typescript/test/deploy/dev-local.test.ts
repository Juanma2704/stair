// SPDX-License-Identifier: Apache-2.0
// `stair dev` on its local server, against fakes (P19.5 V20 to V23): the first run, later ones,
// each failure and each interruption of the set-up, and what a round refuses there.

import assert from "node:assert/strict";
import { test } from "node:test";

import { dev } from "../../src/deploy/dev.ts";
import { claim } from "../../src/deploy/local.ts";
import { createDev, writeDev } from "../../src/deploy/project.ts";
import { type Harness, ID, READY, harness, recordText } from "./local-harness.ts";

const run = (h: Harness, options: object = {}) => dev({ dir: h.dir, env: {}, io: h.io, ...options }, h.deps);
const START = ["docker version", "docker compose version", "docker pull", "docker up", "docker port", "docker exec"];
const EMPTY = [...START.slice(0, 2), "docker down --volumes", ...START.slice(2)];
const SET_UP = [
  "GET /v1/instance as admin-secret",
  "create shop-dev as admin-secret",
  "GET /v1/orgs/dev-new/whoami as admin-secret",
  "POST /v1/orgs/dev-new/service-tokens as admin-secret",
  "PUT /v1/orgs/dev-new/app as admin-secret",
];
const WHOAMI = "GET /v1/orgs/dev-1/whoami as runtime-1";
const ROUND = ["compile", "config http://127.0.0.1:49153 dev-1 admin-secret", "state", "apply"];
/** Whether the claim is free again, which also shows that nothing keeps the process alive. */
const isFree = async (server: string) => {
  const held = await claim(server);
  held?.release();
  return held !== null;
};

test("a first run makes the server and the project, writes the record, applies, and ends with the server", async () => {
  const h = harness();
  assert.equal(await run(h), 0);
  assert.deepEqual(h.log, [...EMPTY, ...SET_UP, "compile", "config http://127.0.0.1:49153 dev-new admin-secret", "state", "apply", "docker down"]);
  const record = h.record();
  assert.ok(record?.where === "local");
  assert.deepEqual(record.project, { org: "dev-new", token: "runtime-new" });
  assert.match(record.id.server, /^stair-shop-[0-9a-f]{6}$/);
  for (const line of ["STAIR_URL=http://127.0.0.1:49153", "STAIR_ORG=dev-new", "STAIR_TOKEN=runtime-new", "applied: nothing changed"]) {
    assert.ok(h.out.includes(line), line);
  }
  assert.ok(!h.out.join("\n").includes("admin-secret") && !h.out.join("\n").includes(record.id.password));
  assert.ok(!recordText(h).includes("admin-secret"));
  assert.ok(await isFree(record.id.server));
});

test("so11: a first run on the open local server makes its org by a first apply, not createOrg", async () => {
  const h = harness({
    before: (step) => {
      if (step.startsWith("GET /v1/instance")) throw Response.json({ single_org: true, org: null });
    },
  });
  assert.equal(await run(h), 0);
  assert.deepEqual(h.log.slice(EMPTY.length, EMPTY.length + 3), [
    "GET /v1/instance as admin-secret",
    "PUT /v1/orgs/shop-dev/config as admin-secret",
    "GET /v1/orgs/shop-dev/whoami as admin-secret",
  ]);
  assert.ok(!h.log.some((l) => l.startsWith("create ")));
  const record = h.record();
  assert.ok(record?.where === "local");
  assert.deepEqual(record.project, { org: "shop-dev", token: "runtime-new" });
});

test("a later run keeps the rows, checks the project, and ignores STAIR_URL", async () => {
  const h = harness({ record: READY });
  assert.equal(await run(h, { env: { STAIR_URL: "http://stair.test", STAIR_ADMIN_TOKEN: "other" } }), 0);
  assert.deepEqual(h.log, [...START, WHOAMI, ...ROUND, "docker down"]);
  assert.deepEqual(h.record(), READY);
  assert.ok(h.out.includes("STAIR_TOKEN=runtime-1"));
});

test("a record whose set-up did not finish starts from empty, on the same server", async () => {
  const h = harness({ record: { ...READY, project: null } as typeof READY });
  assert.equal(await run(h), 0);
  assert.deepEqual(h.log.slice(0, EMPTY.length + SET_UP.length), [...EMPTY, ...SET_UP]);
  assert.deepEqual(h.record(), { where: "local", id: ID, project: { org: "dev-new", token: "runtime-new" } });
});

test("two first runs at once: one makes the project, the other says that it is running", async () => {
  const h = harness();
  const codes = await Promise.all([run(h), run(h)]);
  assert.deepEqual(codes.sort(), [0, 1]);
  assert.equal(h.log.filter((l) => l.startsWith("create ")).length, 1);
  assert.ok(h.out.includes("stair dev is already running for shop"));
});

test("a run that is refused the claim changes nothing", async () => {
  const h = harness({ record: READY });
  const held = await claim(ID.server);
  assert.equal(await run(h), 1);
  assert.deepEqual(h.log, []);
  held?.release();
});

test("a set-up that another run finished before the claim is kept", async () => {
  // The record of this run's first read has no project; it has one once the claim is free.
  const h = harness();
  const id = { server: `${ID.server}-late`, password: "pw" };
  createDev(h.dir, { where: "local", id, project: null });
  const read = h.deps.interrupted;
  h.deps.interrupted = () => {
    writeDev(h.dir, { where: "local", id, project: { org: "dev-1", token: "runtime-1" } });
    return read();
  };
  assert.equal(await run(h), 0);
  assert.ok(!h.log.includes("docker down --volumes"));
  assert.ok(!h.log.some((l) => l.startsWith("create ")));
});

test("a failure of any set-up step says why, removes the server and leaves the record without a project", async () => {
  for (const failed of [...EMPTY, ...SET_UP]) {
    let thrown = false;
    const h = harness({
      before: (step) => {
        if (step === failed && !thrown) {
          // Only the first time: the clean-up runs `down --volumes` too.
          thrown = failed === "docker down --volumes";
          throw new Error("it broke");
        }
      },
    });
    assert.equal(await run(h), 1, failed);
    assert.equal(h.log.at(-1), "docker down --volumes", failed);
    assert.ok(!h.log.includes("compile"), failed);
    const record = h.record();
    assert.ok(record?.where === "local" && record.project === null, failed);
    assert.ok(h.out.length > 0, failed);
    assert.ok(await isFree(record.id.server), failed);
  }
});

test("an interruption during any set-up step sends nothing more, writes no project and exits 0 without a word", async () => {
  for (const at of [...EMPTY, ...SET_UP]) {
    const h = harness({ before: (step, self) => (step === at ? self.interrupt() : undefined) });
    assert.equal(await run(h), 0, at);
    const after = h.log.slice(h.log.indexOf(at) + 1);
    assert.ok(after.every((l) => l.startsWith("docker down")), `${at}: ${after.join(", ")}`);
    assert.equal(h.log.at(-1), "docker down --volumes", at);
    const record = h.record();
    assert.ok(record?.where === "local" && record.project === null, at);
    assert.deepEqual(h.out, [], at);
    assert.ok(await isFree(record.id.server), at);
  }
});

test("a later run that fails or is interrupted removes no volume and keeps the record", async () => {
  for (const at of [...START, WHOAMI]) {
    const failed = harness({
      record: READY,
      before: (step) => {
        if (step === at) throw new Error("it broke");
      },
    });
    assert.equal(await run(failed), 1, at);
    const stopped = harness({ record: READY, before: (step, self) => (step === at ? self.interrupt() : undefined) });
    assert.equal(await run(stopped), 0, at);
    assert.deepEqual(stopped.out, [], at);
    for (const h of [failed, stopped]) {
      assert.ok(!h.log.includes("docker down --volumes"), at);
      assert.deepEqual(h.record(), READY);
      if (h.log.includes("docker up")) assert.equal(h.log.at(-1), "docker down", at);
    }
    assert.ok(await isFree(ID.server));
  }
});

test("a server that no longer knows the project says how to start over; a fault says only itself", async () => {
  for (const status of [401, 403, 404, 503]) {
    const h = harness({
      record: READY,
      before: (step) => {
        if (step === WHOAMI) throw Response.json({ message: "no such org" }, { status });
      },
    });
    assert.equal(await run(h), 1);
    assert.equal(h.out.some((l) => l.includes("Delete .stair/dev.json to start over")), status !== 503);
    assert.ok(!h.log.includes("docker down --volumes"));
    assert.equal(h.log.at(-1), "docker down");
  }
});

test("a Lake table or a materialized view is refused with the reason, the way out and what stays behind", async () => {
  for (const parts of [{ tables: { events: { kind: "lake", columns: [] } } }, { materializedViews: [{ name: "totals" }] }]) {
    const h = harness({ record: READY, parts });
    assert.equal(await run(h), 0);
    assert.ok(!h.log.includes("apply") && !h.log.includes("state"));
    const text = h.out.join("\n");
    for (const part of ["the local server has no Lake", "delete .stair/dev.json", "STAIR_URL", "rows in the local server stay behind"]) {
      assert.ok(text.includes(part), part);
    }
    assert.equal(h.out.filter((l) => l.startsWith("not applied")).length, 1);
  }
});

test("the local server gets no project check, and a later signal changes nothing", async () => {
  const h = harness({ record: READY, before: (step, self) => (step === "docker down" ? self.interrupt("SIGTERM") : undefined) });
  assert.equal(await run(h), 0);
  assert.ok(!h.log.some((l) => l.includes("/v1/orgs as") || l.includes("creator=me")));
  assert.equal(h.log.filter((l) => l === "docker down").length, 1);
});

test("an interruption during a round starts and prints nothing more", async () => {
  for (const at of ["compile", "state", "apply"]) {
    const h = harness({ record: READY, before: (step, self) => (step === at ? self.interrupt() : undefined) });
    assert.equal(await run(h), 0);
    const lines = h.out.length;
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.deepEqual(h.log.slice(h.log.indexOf(at) + 1), ["docker down"], at);
    assert.equal(h.out.length, lines);
    assert.ok(!h.out.some((l) => l.startsWith("applied")), at);
  }
});

test("a loop that breaks stops the server", async () => {
  const h = harness({ record: READY });
  h.deps.scan = () => Promise.reject(new Error("EACCES stair/"));
  assert.equal(await run(h), 1);
  assert.equal(h.log.at(-1), "docker down");
  assert.ok(h.out.includes("EACCES stair/"));
});

test("--lake without Lakekeeper's terms accepted, or on a named server, exits 2 before any effect", async () => {
  for (const env of [{}, { STAIR_URL: "https://x", STAIR_LAKEKEEPER_ACCEPT_TERMS: "true" }]) {
    const h = harness();
    assert.equal(await run(h, { env, lake: true }), 2);
    assert.deepEqual(h.log, []);
  }
});

test("--lake on a project whose server runs without Docker exits 2 before any effect", async () => {
  const h = harness({ record: { ...READY, id: { ...ID, native: true } } as typeof READY });
  assert.equal(await run(h, { env: { STAIR_LAKEKEEPER_ACCEPT_TERMS: "true" }, lake: true }), 2);
  assert.deepEqual(h.log, []);
  assert.ok(h.out.some((l) => l.includes("delete .stair/")));
});

test("--organization on a local server exits 2 before any effect", async () => {
  for (const record of [undefined, READY]) {
    const h = harness({ record });
    assert.equal(await run(h, { organization: "org_01" }), 2);
    assert.deepEqual(h.log, []);
    assert.deepEqual(h.record(), record ?? null);
  }
});
