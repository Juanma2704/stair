// SPDX-License-Identifier: Apache-2.0
// `stair dev --start` against fakes (P19.5 V26 to V29, V31): when the command starts, what it is
// given, what keeps it running, and each way that both end.

import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import type { StateRow } from "../../src/config.ts";
import { main } from "../../src/deploy/cli.ts";
import { commandEnv, dev } from "../../src/deploy/dev.ts";
import { RetryableError } from "../../src/errors.ts";
import { type Harness, LIVE, READY, type Script, harness } from "./local-harness.ts";

const run = (h: Harness, env = {}) => dev({ dir: h.dir, start: "app dev", env, io: h.io }, h.deps);
const row = (state: string, detail = "", name = "notes"): StateRow => ({ kind: "table", name, state, detail });
const count = (h: Harness, line: string) => h.log.filter((l) => l === line).length;

test("the command gets the dev project's values, and nothing that administers or deploys", () => {
  const production = { STAIR_URL: "https://prod", STAIR_ORG: "prod", STAIR_TOKEN: "prod-token", STAIR_ADMIN_TOKEN: "admin", STAIR_DEPLOY_KEY: "key", PATH: "/bin" };
  assert.deepEqual(commandEnv(production, { url: "http://127.0.0.1:1", org: "dev-1", token: "t" }), {
    PATH: "/bin",
    STAIR_URL: "http://127.0.0.1:1",
    STAIR_ORG: "dev-1",
    STAIR_TOKEN: "t",
  });
});

test("a started command has the runtime token, and no value is printed", async () => {
  const h = harness({ record: READY });
  assert.equal(await run(h, { STAIR_URL: "https://prod", STAIR_TOKEN: "prod-token", STAIR_ADMIN_TOKEN: "x" }), 0);
  assert.deepEqual(h.started.map(({ cmd, env }) => [cmd, { ...env }]), [
    ["app dev", { STAIR_URL: "http://127.0.0.1:49153", STAIR_ORG: "dev-1", STAIR_TOKEN: "runtime-1" }],
  ]);
  assert.ok(!h.out.some((l) => l.includes("STAIR_") || l.includes("runtime-1")));
});

/** The states of each look: the merge reads one first in each round. */
const looks = (...states: StateRow[][]) => {
  let at = 0;
  return () => states[Math.min(at++, states.length - 1)];
};

/** One save, after the command started. */
const saveOnce = () => {
  let saved = false;
  return (h: Harness) => {
    if (h.started.length === 1 && !saved) {
      saved = true;
      h.save();
    }
  };
};

test("the command starts once, after the first time all is live, also when nothing was created", async () => {
  // Round 1: the merge, two pending looks, then live. Then a save and a good second round.
  const h = harness({ record: READY, state: looks([], [row("pending")], [], LIVE), onSleep: saveOnce() });
  assert.equal(await run(h), 0);
  const start = h.log.indexOf("start app dev");
  assert.equal(h.log.slice(0, start).filter((l) => l === "state").length, 4);
  assert.equal(count(h, "start app dev"), 1);
  assert.ok(count(h, "apply") >= 2);
});

test("a compile error, a refusal or a dead server afterwards does not end the command", async () => {
  for (const failure of ["compile", "apply"]) {
    let failed = 0;
    const h = harness({
      record: READY,
      idle: 60,
      before: (step, self) => {
        if (step === failure && self.started.length === 1 && failed === 0) {
          failed += 1;
          throw failure === "compile" ? new Error("compile failed: x") : new RetryableError("no answer", { code: "unavailable" });
        }
      },
      onSleep: saveOnce(),
    });
    assert.equal(await run(h), 0);
    assert.equal(failed, 1, failure);
    assert.equal(count(h, "start app dev"), 1);
    // Only the interruption at the end told it to end.
    assert.equal(h.log.filter((l) => l.startsWith("SIG")).length, 1);
  }
});

test("a pending object is named once after 300 seconds, and the looks go on until it is live", async () => {
  const h = harness({ record: READY, idle: 5_000, state: (look) => (look < 1_500 ? [row("pending")] : LIVE), onSleep: (self) => void (self.started.length && self.interrupt()) });
  assert.equal(await run(h), 0);
  assert.deepEqual(h.out.filter((l) => l.startsWith("still pending")), ["still pending: table notes"]);
  assert.equal(h.started.length, 1);
  assert.ok(h.clock() > 400_000);
});

test("a save ends the looks", async () => {
  const h = harness({
    record: READY,
    state: () => [row("pending")],
    before: (step, self) => {
      if (step === "state" && count(self, "compile") === 1 && count(self, "state") === 3) self.save();
    },
  });
  assert.equal(await run(h), 0);
  assert.equal(count(h, "compile"), 2);
  assert.equal(h.started.length, 0);
});

test("an unknown object prints its reason and pauses 1, 2, 4 seconds, though each apply is good", async () => {
  const at: number[] = [];
  const h = harness({
    record: READY,
    idle: 60,
    state: () => [row("unknown", "catalog timeout", "")],
    before: (step, self) => {
      if (step === "compile") at.push(self.clock());
    },
  });
  assert.equal(await run(h), 0);
  assert.deepEqual(at.slice(1, 4).map((t, i) => t - at[i] - 300), [1_000, 2_000, 4_000]);
  assert.ok(h.out.includes("tables unknown: catalog timeout"));
  assert.equal(h.started.length, 0);
});

test("a failed read of the state is tried again with a pause", async () => {
  let reads = 0;
  const h = harness({
    record: READY,
    before: (step) => {
      // The first read is the merge's.
      if (step === "state" && ++reads === 2) throw new Error("no reply");
    },
  });
  assert.equal(await run(h), 0);
  assert.ok(h.out.includes("could not read the state: no reply"));
  assert.equal(count(h, "compile"), 2);
  assert.equal(h.started.length, 1);
});

test("a failed object is printed, and nothing looks again before a save", async () => {
  const h = harness({ record: READY, state: () => [row("retired", "name is taken")] });
  assert.equal(await run(h), 0);
  assert.ok(h.out.includes("table notes retired: name is taken"));
  assert.equal(count(h, "state"), 2);
  assert.equal(count(h, "compile"), 1);
  assert.equal(h.started.length, 0);
});

/** Interrupts, or ends the command, once it runs. */
async function ended(how: (h: Harness) => void, script: Script = {}) {
  let done = false;
  const h = harness({
    record: READY,
    idle: 10_000,
    onSleep: (self) => {
      if (self.started.length === 1 && !done) {
        done = true;
        self.log.push(`end at ${self.clock()}`);
        how(self);
      }
    },
    ...script,
  });
  const code = await run(h);
  const from = h.log.findIndex((l) => l.startsWith("end at"));
  const start = Number(h.log[from].slice(7));
  const lines = h.out.length;
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(h.out.length, lines);
  return { code, after: h.log.slice(from + 1).map((l) => l.replace(/ at (\d+)$/, (_, t) => ` +${Number(t) - start}`)) };
}

test("when the command ends, the server stops and its code is the answer", async () => {
  for (const code of [0, 3]) {
    assert.deepEqual(await ended((h) => h.started[0].end(code)), { code, after: ["docker down"] });
  }
});

test("Ctrl-C waits for the command, which the terminal has told, and answers 0", async () => {
  const both = (h: Harness) => {
    h.interrupt("SIGINT");
    h.started[0].end(130);
  };
  assert.deepEqual(await ended(both), { code: 0, after: ["docker down"] });
});

test("a command that ignores Ctrl-C gets SIGTERM after 5 seconds and SIGKILL after 5 more", async () => {
  const stubborn: Script = { onSignal: (name, end) => name === "SIGKILL" && end(137) };
  assert.deepEqual(await ended((h) => h.interrupt("SIGINT"), stubborn), { code: 0, after: ["SIGTERM +5000", "SIGKILL +10000", "docker down"] });
});

test("SIGTERM and a closed terminal tell the command at once", async () => {
  for (const signal of ["SIGTERM", "SIGHUP"] as const) {
    assert.deepEqual(await ended((h) => h.interrupt(signal)), { code: 0, after: ["SIGTERM +0", "docker down"] });
  }
});

test("--start is for dev, and exits 2 on a project of a named server before any request", async () => {
  const h = harness({ record: { where: "named", org: "dev-1" } });
  for (const env of [{}, { STAIR_URL: "http://stair.test", STAIR_ADMIN_TOKEN: "admin" }]) {
    assert.equal(await main(["dev", "--start", "app dev", "--dir", h.dir], env, h.io, h.deps), 2);
  }
  assert.ok(h.out.some((l) => l.includes("named server")));
  const dir = mkdtempSync(join(tmpdir(), "stair-start-"));
  writeFileSync(join(dir, "stair.json"), JSON.stringify({ app: "shop" }));
  for (const args of [["deploy"], ["plan"], ["init", "--app", "shop"]]) {
    assert.equal(await main([...args, "--start", "x", "--dir", dir], {}, h.io, h.deps), 2, args[0]);
  }
  assert.equal(await main(["dev", "--start", " ", "--dir", dir], {}, h.io, h.deps), 2);
  assert.deepEqual(h.log, []);
});
