// SPDX-License-Identifier: Apache-2.0
// `stair/_generated/api.ts` (P19.10 D1): the functions of each file, the last one kept when a
// file fails to load, and the starter's committed copy.

import assert from "node:assert/strict";
import { mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { PACKAGE, built } from "../fixtures/declare/built.ts";

// The built copy: the declarations import `stairlabs`, whose brand only it recognizes.
built();
const { load } = await import("../../dist/deploy/load.js");
const { writeApi } = await import("../../dist/deploy/codegen.js");

const STARTER = join(PACKAGE, "starter");

test("the api file names each module with a function by its path, and survives a broken file", async () => {
  // Inside the package, so the build finds `stairlabs`.
  const project = join(PACKAGE, ".stair", "codegen-test");
  const folder = join(project, "stair");
  const api = join(folder, "_generated", "api.ts");
  rmSync(project, { recursive: true, force: true });
  try {
    mkdirSync(join(folder, "admin"), { recursive: true });
    const body = `import { query, table, c } from "stairlabs/declare";\nconst t = table("t", { id: c.text().key() });\nexport const all = query({ args: {}, body: () => t.where({}) });\n`;
    writeFileSync(join(folder, "notes.ts"), body);
    writeFileSync(join(folder, "admin", "users.ts"), body.replace("all", "everyone").replace('table("t"', 'table("u"'));
    writeFileSync(join(folder, "tables.ts"), `export const LIMIT = 1;\n`);

    writeApi(await load(folder));
    const written = readFileSync(api, "utf8");
    assert.match(written, /import type \* as m0 from "\.\.\/admin\/users\.js";\nimport type \* as m1 from "\.\.\/notes\.js";/);
    assert.match(written, /"admin": \{\n    "users": ApiFromModule<typeof m0>;\n  \};\n  "notes": ApiFromModule<typeof m1>;/);
    assert.doesNotMatch(written, /tables/);

    writeFileSync(join(folder, "notes.ts"), "throw new Error('broken');\n");
    writeApi(await load(folder));
    assert.equal(readFileSync(api, "utf8"), written);
  } finally {
    rmSync(project, { recursive: true, force: true });
  }
});

test("the starter's committed api file is what stair writes", async () => {
  const api = join(STARTER, "stair", "_generated", "api.ts");
  const committed = readFileSync(api, "utf8");
  try {
    writeApi(await load(join(STARTER, "stair")));
    assert.equal(readFileSync(api, "utf8"), committed);
  } finally {
    writeFileSync(api, committed);
    rmSync(join(STARTER, ".stair", "build"), { recursive: true, force: true });
  }
});
