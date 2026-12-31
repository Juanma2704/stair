// SPDX-License-Identifier: Apache-2.0
// One `stair dev` at a time (P19.5 V15), with real processes: a second one is refused whatever its
// temporary folder, and a killed one blocks nobody.

import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { claim, newServerId } from "../../src/deploy/local.ts";

const MODULE = new URL("../../src/deploy/local.ts", import.meta.url).href;

/** A process that claims `server`, prints whether it got it, and stays alive if it did. */
async function other(server: string): Promise<{ got: boolean; child: ChildProcess }> {
  const code = `const { claim } = await import(${JSON.stringify(MODULE)}); console.log((await claim(${JSON.stringify(server)})) !== null);`;
  const child = spawn(process.execPath, ["--input-type=module", "-e", code], {
    env: { ...process.env, TMPDIR: mkdtempSync(join(tmpdir(), "stair-claim-")) },
    stdio: ["ignore", "pipe", "inherit"],
  });
  const [text] = (await once(child.stdout!, "data")) as [Buffer];
  return { got: text.toString().trim() === "true", child };
}

test("a second process gets no claim, and a killed one leaves none", async () => {
  const { server } = newServerId("a".repeat(56));
  const first = await other(server);
  assert.equal(first.got, true);
  assert.equal((await other(server)).got, false);
  assert.equal(await claim(server), null);
  const another = await claim(newServerId("a".repeat(56)).server);
  assert.notEqual(another, null);
  another?.release();

  first.child.kill("SIGKILL");
  await once(first.child, "exit");
  const third = await claim(server);
  assert.notEqual(third, null);
  assert.equal((await other(server)).got, false);
  third?.release();
});

test("a released claim is free at once", async () => {
  const { server } = newServerId("shop");
  (await claim(server))?.release();
  const again = await claim(server);
  assert.notEqual(again, null);
  again?.release();
});
