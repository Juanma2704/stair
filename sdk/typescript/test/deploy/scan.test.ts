// SPDX-License-Identifier: Apache-2.0
// The default `scan` on real files (P19.5 V10): each way an editor saves changes it, and nothing
// else does.

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { defaultDeps } from "../../src/deploy/cli.ts";

const { scan } = defaultDeps();

function project() {
  const folder = join(mkdtempSync(join(tmpdir(), "stair-scan-")), "stair");
  mkdirSync(join(folder, "more"), { recursive: true });
  writeFileSync(join(folder, "tables.ts"), "one");
  writeFileSync(join(folder, "more", "notes.ts"), "one");
  return folder;
}

test("a scan of an unchanged folder is the same", async () => {
  const folder = project();
  assert.equal(await scan(folder), await scan(folder));
  assert.notEqual(await scan(folder), "");
});

test("a write, a new file, a deleted one and a file one folder down are seen", async () => {
  const folder = project();
  let last = await scan(folder);
  const look = async (change: () => void) => {
    change();
    const next = await scan(folder);
    assert.notEqual(next, last);
    last = next;
  };
  await look(() => writeFileSync(join(folder, "tables.ts"), "two and more"));
  await look(() => writeFileSync(join(folder, "added.ts"), "new"));
  await look(() => rmSync(join(folder, "added.ts")));
  await look(() => writeFileSync(join(folder, "more", "notes.ts"), "two and more"));
});

test("a file replaced four times is seen each time, also with the same size", async () => {
  const folder = project();
  let last = await scan(folder);
  for (const text of ["two", "six", "ten", "one"]) {
    writeFileSync(join(folder, "..", "saved"), text);
    renameSync(join(folder, "..", "saved"), join(folder, "tables.ts"));
    const next = await scan(folder);
    assert.notEqual(next, last);
    last = next;
  }
});

test("sed -i is seen", { skip: process.platform !== "linux" }, async () => {
  const folder = project();
  const before = await scan(folder);
  execFileSync("sed", ["-i", "s/one/two/", join(folder, "tables.ts")]);
  assert.notEqual(await scan(folder), before);
});

test("a missing folder is an empty scan, and files that vanish meanwhile are left out", async () => {
  const folder = project();
  assert.equal(await scan(join(folder, "none")), "");
  for (let i = 0; i < 300; i += 1) {
    writeFileSync(join(folder, `f${i}.ts`), "x");
  }
  const scans = Array.from({ length: 20 }, () => scan(folder));
  rmSync(folder, { recursive: true });
  await Promise.all(scans);
  assert.equal(await scan(folder), "");
});
