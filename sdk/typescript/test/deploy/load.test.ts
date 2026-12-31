// SPDX-License-Identifier: Apache-2.0
// Loading `stair/` (V41): one esbuild build into `.stair/build/`, emptied first; an
// extension-less import and a `tsconfig` `paths` alias load; a handle two files import is one
// object.

import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { after, test } from "node:test";

import { built, cleanBuild, fixture } from "../fixtures/declare/built.ts";

built();
const { load } = await import("../../dist/deploy/load.js");

after(() => cleanBuild("loading"));

test("an extension-less import and a paths alias load, and the shared handle is one object", async () => {
  const loaded = await load(join(fixture("loading"), "stair"));
  assert.deepEqual(loaded.problems, []);
  assert.deepEqual(
    loaded.modules.map((m: { file: string }) => m.file),
    ["stair/by_customer.ts", "stair/by_id.ts", "stair/tables.ts"],
  );
  const namespace = (file: string) => loaded.modules.find((m: { file: string }) => m.file === file).namespace;
  const orders = namespace("stair/tables.ts").orders;
  assert.equal(namespace("stair/by_id.ts").viaRelative.table, orders);
  assert.equal(namespace("stair/by_customer.ts").viaAlias.table, orders);
  assert.deepEqual(
    loaded.exports.map((e: { file: string; name: string; kind: string }) => `${e.file} ${e.name} ${e.kind}`),
    ["stair/by_customer.ts ordersOf query", "stair/by_id.ts orderById query", "stair/tables.ts orders table"],
  );
});

test("the build folder is emptied before the build", async () => {
  const stale = join(fixture("loading"), ".stair", "build", "stale.js");
  mkdirSync(join(fixture("loading"), ".stair", "build"), { recursive: true });
  writeFileSync(stale, "export const old = 1;\n");
  await load(join(fixture("loading"), "stair"));
  assert.equal(existsSync(stale), false);
  assert.equal(existsSync(join(fixture("loading"), ".stair", "build", "tables.mjs")), true);
});

test("the loading fixture compiles to its expected.json", async () => {
  const { compile, documentText } = await import("../../dist/deploy/compile.js");
  const loaded = await load(join(fixture("loading"), "stair"));
  const parts = compile(loaded);
  assert.deepEqual(parts.problems, []);
  assert.equal(documentText(parts), readFileSync(join(fixture("loading"), "expected.json"), "utf8"));
});
