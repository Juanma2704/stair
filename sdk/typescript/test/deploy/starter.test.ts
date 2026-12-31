// SPDX-License-Identifier: Apache-2.0
// The starter as files (P19.5 V32 to V34): `stair/` compiles to one table and two functions that
// filter by owner, the app type-checks, and only its data module reaches stair. `test/starter/`
// runs it.

import assert from "node:assert/strict";
import { readFileSync, readdirSync, rmSync } from "node:fs";
import { join, relative } from "node:path";
import { after, test } from "node:test";

import ts from "typescript";

import { PACKAGE, built } from "../fixtures/declare/built.ts";

built();
const { load, formatProblem } = await import("../../dist/deploy/load.js");
const { checkBodies } = await import("../../dist/deploy/check.js");
const { compile } = await import("../../dist/deploy/compile.js");

const STARTER = join(PACKAGE, "starter");
after(() => rmSync(join(STARTER, ".stair"), { recursive: true, force: true }));

const read = (name: string) => readFileSync(join(STARTER, name), "utf8");
/** The app's own TypeScript files. Not one recursive read: `node_modules/stairlabs` leads back to this package. */
const sources = ["app", "lib", "stair"].flatMap((folder) =>
  readdirSync(join(STARTER, folder), { recursive: true, encoding: "utf8" })
    .filter((name) => /\.tsx?$/.test(name))
    .map((name) => `${folder}/${name.replaceAll("\\", "/")}`),
);

const loaded = await load(join(STARTER, "stair"));
const parts = compile(loaded);

test("stair/ compiles with no problem to one table and three functions", () => {
  const problems = [...loaded.problems, ...checkBodies(loaded), ...parts.problems];
  assert.deepEqual(problems.map(formatProblem), []);
  assert.deepEqual(Object.keys(parts.tables), ["notes"]);
  assert.deepEqual(parts.functions.map((f: { name: string }) => f.name).sort(), ["add_note", "notes_of", "remove_note_of"]);
  assert.deepEqual([...parts.schedules, ...parts.materializedViews, ...parts.pipelines, ...parts.retired], []);
});

test("each function filters by the owner that its caller names", () => {
  for (const { name, sql } of parts.functions as { name: string; sql: string }[]) {
    // An insert has no `where`: it stores the caller's `who` as the owner.
    const owned = name === "add_note" ? /\("id", "owner", [^)]*\) values \(note, who,/i : /where[\s\S]*"owner" = "?who"?/i;
    assert.match(sql, owned, name);
  }
});

test("only lib/data.ts and stair/ import stairlabs", () => {
  const users = sources.filter((name) => read(name).includes("stairlabs")).sort();
  assert.deepEqual(users, ["lib/data.ts", "stair/_generated/api.ts", "stair/notes.ts", "stair/tables.ts"]);
});

test("the data module exports three functions, and none takes an owner", () => {
  const file = ts.createSourceFile("data.ts", read("lib/data.ts"), ts.ScriptTarget.ESNext);
  const exported = file.statements.filter((s) => ts.canHaveModifiers(s) && ts.getModifiers(s)?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword));
  const functions = exported.filter(ts.isFunctionDeclaration).map((f) => [f.name?.text, f.parameters.map((p) => p.name.getText(file))]);
  assert.deepEqual(functions, [
    ["listNotes", []],
    ["addNote", ["text"]],
    ["removeNote", ["id"]],
  ]);
  assert.equal(exported.filter((s) => !ts.isInterfaceDeclaration(s)).length, 3);
});

test("the scripts are the two of the design, and every dependency is one exact version", () => {
  const { scripts, dependencies, devDependencies } = JSON.parse(read("package.json"));
  assert.equal(scripts.dev, 'stair dev --start "next dev"');
  assert.equal(scripts.build, 'stair deploy --cmd "next build"');
  const { "stairlabs": sdk, ...others } = { ...dependencies, ...devDependencies };
  assert.equal(sdk, "file:..");
  for (const [name, version] of Object.entries(others)) {
    assert.match(String(version), /^\d+\.\d+\.\d+$/, name);
  }
});

test("the app type-checks", () => {
  const config = ts.readConfigFile(join(STARTER, "tsconfig.json"), (file) => ts.sys.readFile(file));
  const { options } = ts.parseJsonConfigFileContent(config.config, ts.sys, STARTER);
  const program = ts.createProgram(sources.map((name) => join(STARTER, name)), { ...options, noEmit: true, incremental: false });
  const diagnostics = ts.getPreEmitDiagnostics(program).map((d) => `${relative(STARTER, d.file?.fileName ?? "")}: ${ts.flattenDiagnosticMessageText(d.messageText, "\n")}`);
  assert.deepEqual(diagnostics, []);
});
