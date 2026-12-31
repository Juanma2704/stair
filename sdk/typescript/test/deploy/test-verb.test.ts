// SPDX-License-Identifier: Apache-2.0
// `stair test` against fakes: a new server, one apply, the command, and nothing left behind.

import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { testApp } from "../../src/deploy/dev.ts";
import { readSeed } from "../../src/deploy/seed.ts";
import { type Harness, type Script, harness } from "./local-harness.ts";

/** Runs `test` and, when the command starts, ends it with `code`. */
async function run(script: Script, code = 0): Promise<{ h: Harness; exit: number }> {
  const h: Harness = harness({ idle: Number.POSITIVE_INFINITY, ...script });
  const { start } = h.deps;
  h.deps.start = (cmd, env, cwd) => {
    const command = start(cmd, env, cwd);
    h.started.at(-1)?.end(code);
    return command;
  };
  const exit = await testApp({ dir: h.dir, env: { STAIR_URL: "http://elsewhere", STAIR_ADMIN_TOKEN: "other" }, io: h.io }, h.deps);
  return { h, exit };
}

test("the command runs on a new server with the app's values, and its code is the answer", async () => {
  const { h, exit } = await run({}, 3);
  assert.equal(exit, 3);
  assert.equal(h.started[0].cmd, "node --test");
  const { STAIR_URL, STAIR_ORG, STAIR_TOKEN, STAIR_ADMIN_TOKEN } = h.started[0].env;
  assert.deepEqual([STAIR_URL, STAIR_ORG, STAIR_TOKEN, STAIR_ADMIN_TOKEN], ["http://127.0.0.1:49153", "dev-new", "runtime-new", undefined]);
  assert.ok(h.log.indexOf("apply") < h.log.indexOf("start node --test"));
  assert.equal(h.log.at(-1), "docker down --volumes");
  assert.equal(h.record(), null);
});

test("a server that does not apply runs no command and is removed", async () => {
  const { h, exit } = await run({ before: (step) => { if (step === "compile") throw new Error("bad file"); } });
  assert.equal(exit, 1);
  assert.equal(h.started.length, 0);
  assert.equal(h.log.at(-1), "docker down --volumes");
});

test("an object that stays pending ends the run", async () => {
  const { h, exit } = await run({ state: () => [] });
  assert.equal(exit, 1);
  assert.ok(h.out.includes("still pending: table notes"));
  assert.equal(h.started.length, 0);
});

test("an interrupted command is ended and the run fails", async () => {
  const h: Harness = harness({ idle: Number.POSITIVE_INFINITY, before: () => {} });
  const { start } = h.deps;
  h.deps.start = (cmd, env, cwd) => {
    setImmediate(() => h.interrupt("SIGTERM"));
    return start(cmd, env, cwd);
  };
  assert.equal(await testApp({ dir: h.dir, env: {}, io: h.io }, h.deps), 1);
  assert.ok(h.log.some((line) => line.startsWith("SIGTERM")));
  assert.equal(h.log.at(-1), "docker down --volumes");
});

test("a seed file is read whole, and a malformed one is refused with its path", () => {
  const h = harness();
  const folder = join(h.dir, "stair");
  mkdirSync(folder);
  assert.equal(readSeed(folder), null);
  writeFileSync(join(folder, "seed.json"), '{"b":[{"id":1}],"a":[]}');
  assert.deepEqual(readSeed(folder), [["b", [{ id: 1 }]], ["a", []]]);
  for (const bad of ["[]", '{"a":{}}', '{"a":[1]}', "{"]) {
    writeFileSync(join(folder, "seed.json"), bad);
    assert.throws(() => readSeed(folder), /seed\.json/);
  }
});
