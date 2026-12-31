// SPDX-License-Identifier: Apache-2.0
// D2's body rule (V36): each refusal file of the `refuse-body` fixture gives exactly one
// problem with its source line, its export and the rule; literal constants pass.

import assert from "node:assert/strict";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { built, fixture } from "../fixtures/declare/built.ts";

built();
const { checkBodies } = await import("../../dist/deploy/check.js");

interface Problem {
  level: string;
  file: string;
  line: number;
  export: string;
  rule: string;
}

const project = fixture("refuse-body");
const files = readdirSync(join(project, "stair"))
  .sort()
  .map((name) => join(project, "stair", name));
const problems: Problem[] = checkBodies({ project, files });

/** File, line, export and a fragment of the rule, per refusal case. */
const CASES: [string, number, string, string][] = [
  ["stair/env.ts", 7, "fromEnv", "`process` is not an argument"],
  ["stair/helper.ts", 7, "withHelper", "`shout` is imported from another file and is not a stair declaration"],
  ["stair/meta.ts", 7, "withMeta", "`import.meta` is not allowed"],
  ["stair/new_target.ts", 8, "withNewTarget", "`new.target` is not allowed"],
  ["stair/dynamic.ts", 8, "withImport", "dynamic `import()` is not allowed"],
  ["stair/if_test.ts", 8, "paramIf", "a Param is used as a condition"],
  ["stair/not.ts", 7, "paramNot", "an operand of `!`"],
  ["stair/and.ts", 7, "paramAnd", "an operand of `&&`"],
  ["stair/nullish.ts", 7, "paramNullish", "an operand of `??`"],
  ["stair/equals.ts", 7, "paramEquals", "an operand of `==`"],
  ["stair/secret.ts", 9, "withSecret", "`KEY` is not an argument, a stair declaration, a builder import or a literal constant"],
];

for (const [file, line, exportName, rule] of CASES) {
  test(`${file} gives one problem: ${rule}`, () => {
    const found = problems.filter((p) => p.file === file);
    assert.equal(found.length, 1, JSON.stringify(found));
    assert.equal(found[0].level, "error");
    assert.equal(found[0].line, line);
    assert.equal(found[0].export, exportName);
    assert.ok(found[0].rule.includes(rule), found[0].rule);
  });
}

test("a literal constant and an object of literals pass, and so do the shared files", () => {
  for (const file of ["stair/literals.ts", "stair/tables.ts", "stair/helpers.ts"]) {
    assert.deepEqual(
      problems.filter((p) => p.file === file),
      [],
    );
  }
  assert.equal(problems.length, CASES.length);
});

test("a list body: each dropped statement, message and condition is refused once, by line", () => {
  const load = (name: string) => {
    const root = fixture(name);
    return checkBodies({ project: root, files: readdirSync(join(root, "stair")).sort().map((file) => join(root, "stair", file)) });
  };
  assert.deepEqual(
    load("refuse-multi").map((p: Problem) => [p.file, p.line, p.export]),
    [
      ["stair/dropped.ts", 8, "droppedStatement"],
      ["stair/dropped_const.ts", 8, "droppedConst"],
      ["stair/later_dropped.ts", 9, "laterDropped"],
      ["stair/message.ts", 9, "constMessage"],
      ["stair/unless_param.ts", 7, "paramInUnless"],
    ],
  );
  assert.deepEqual(load("multi-statement"), []);
  assert.deepEqual(load("run-later"), []);
});
