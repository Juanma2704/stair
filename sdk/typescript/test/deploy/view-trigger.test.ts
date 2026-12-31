// SPDX-License-Identifier: Apache-2.0
// A trigger bound to a view itself (P19.3 D4): no `pipeline([…])` is needed for one view.

import assert from "node:assert/strict";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { PACKAGE, built } from "../fixtures/declare/built.ts";

built();
const { load, formatProblem } = await import("../../dist/deploy/load.js");
const { compile } = await import("../../dist/deploy/compile.js");

test("every on a view makes a pipeline of that view, named from its export", async () => {
  // Inside the package, so the build finds `stairlabs`.
  const project = join(PACKAGE, ".stair", "view-trigger-test");
  rmSync(project, { recursive: true, force: true });
  try {
    mkdirSync(join(project, "stair"), { recursive: true });
    writeFileSync(
      join(project, "stair", "jobs.ts"),
      `import { c, every, materializedView, table } from "stairlabs/declare";
export const orders = table("orders", { id: c.bigint().key(), status: c.text() });
export const byStatus = materializedView("by_status", { tables: [orders], body: (_run, db) => db.selectFrom("orders").select("status") });
export const byStatusHourly = every("1h", byStatus);
`,
    );
    const loaded = await load(join(project, "stair"));
    const parts = compile(loaded);
    assert.deepEqual([...loaded.problems, ...parts.problems].map(formatProblem), []);
    assert.deepEqual(parts.pipelines.map((p: { name: string; views: string[] }) => [p.name, p.views]), [["by_status", ["by_status"]]]);
  } finally {
    rmSync(project, { recursive: true, force: true });
  }
});
