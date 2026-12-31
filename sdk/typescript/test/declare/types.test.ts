// SPDX-License-Identifier: Apache-2.0
// The types of the builders (V9, PD25, PD27; D4): each fixture compiles with no diagnostics, and
// each expected error appears once its expectation line is removed.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import ts from "typescript";

import { built, fixture } from "../fixtures/declare/built.ts";

built();

const options: ts.CompilerOptions = {
  target: ts.ScriptTarget.ES2022,
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  strict: true,
  noEmit: true,
  skipLibCheck: true,
};

/** The diagnostics of `file` with `text` as its content. */
function diagnostics(file: string, text: string): string[] {
  const host = ts.createCompilerHost(options);
  const original = host.readFile;
  host.readFile = (name) => (name === file ? text : original(name));
  return ts.getPreEmitDiagnostics(ts.createProgram([file], options, host)).map((d) => ts.flattenDiagnosticMessageText(d.messageText, "\n"));
}

for (const [name, count] of [
  ["writes.ts", 14],
  ["bindings.ts", 6],
  ["synced.ts", 6],
  ["columns.ts", 22],
] as const) {
  test(`${name}: every type holds, and each of the ${count} expected errors is real`, () => {
    const file = join(fixture("typecheck"), "stair", name);
    const source = readFileSync(file, "utf8");
    assert.deepEqual(diagnostics(file, source), []);
    const lines = source.split("\n");
    const expected = lines.flatMap((line, i) => (line.trim().startsWith("// @ts-expect-error") ? [i] : []));
    assert.equal(expected.length, count);
    for (const i of expected) {
      assert.notDeepEqual(diagnostics(file, lines.toSpliced(i, 1).join("\n")), [], lines[i]);
    }
  });
}
