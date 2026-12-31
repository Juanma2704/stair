// SPDX-License-Identifier: Apache-2.0
// `stair new` (P19.5 V39), what the package carries (V40), and the fixture that the release script
// deploys (D3's Lake table and view).

import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";

import { main } from "../../src/deploy/cli.ts";
import type { AdminDeps } from "../../src/deploy/init.ts";
import { PACKAGE, built } from "../fixtures/declare/built.ts";

built();
const { load, formatProblem } = await import("../../dist/deploy/load.js");
const { checkBodies } = await import("../../dist/deploy/check.js");
const { compile } = await import("../../dist/deploy/compile.js");

const { version } = JSON.parse(readFileSync(join(PACKAGE, "package.json"), "utf8")) as { version: string };
const parent = () => mkdtempSync(join(tmpdir(), "stair-new-"));
/** Any use of an effect fails the test. */
const NONE = new Proxy({}, { get: (_, name) => assert.fail(`new used ${String(name)}`) }) as AdminDeps;

async function stairNew(...args: string[]) {
  const out: string[] = [];
  const io = { out: (line: string) => out.push(line), err: (line: string) => out.push(line) };
  return { code: await main(["new", ...args], {}, io, NONE), out };
}

const STARTER_FILES = execFileSync("git", ["ls-files", "starter"], { cwd: PACKAGE, encoding: "utf8" })
  .trim()
  .split("\n")
  .map((name) => name.replace(/^starter\//, ""))
  .sort();
const filesIn = (folder: string) =>
  readdirSync(folder, { recursive: true, withFileTypes: true })
    .filter((entry) => entry.isFile())
    .map((entry) => join(entry.parentPath, entry.name).slice(folder.length + 1).replaceAll("\\", "/"))
    .sort();

test("new writes the starter into a missing or an empty folder, with its name and this version", async () => {
  for (const exists of [false, true]) {
    const folder = join(parent(), "MyShop");
    if (exists) mkdirSync(folder);
    const { code, out } = await stairNew(folder);
    assert.equal(code, 0);
    assert.deepEqual(out.slice(1), ["  npm install", "  npm run dev"]);
    assert.deepEqual(filesIn(folder), STARTER_FILES.map((name) => (name === "_gitignore" ? ".gitignore" : name)).sort());
    const json = JSON.parse(readFileSync(join(folder, "package.json"), "utf8"));
    assert.deepEqual([json.name, json.dependencies["stairlabs"]], ["myshop", version]);
    assert.deepEqual(JSON.parse(readFileSync(join(folder, "stair.json"), "utf8")), { app: "myshop", folder: "stair" });
    assert.ok(readFileSync(join(folder, ".gitignore"), "utf8").includes(".stair/"));
  }
});

test("new works in the current folder", async () => {
  const folder = join(parent(), "shop");
  mkdirSync(folder);
  const before = process.cwd();
  process.chdir(folder);
  try {
    assert.equal((await stairNew(".")).code, 0);
  } finally {
    process.chdir(before);
  }
  assert.equal(JSON.parse(readFileSync(join(folder, "stair.json"), "utf8")).app, "shop");
});

test("a folder with a file, and a file, are left as they are", async () => {
  const folder = parent();
  writeFileSync(join(folder, ".env"), "SECRET=1");
  assert.equal((await stairNew(folder)).code, 1);
  assert.deepEqual(readdirSync(folder), [".env"]);
  assert.equal((await stairNew(join(folder, ".env"))).code, 1);
  assert.equal(readFileSync(join(folder, ".env"), "utf8"), "SECRET=1");
});

test("no usable name, no folder or a flag exits 2 and writes nothing", async () => {
  const folder = parent();
  assert.equal((await stairNew(join(folder, "日本"))).code, 2);
  assert.equal((await stairNew()).code, 2);
  assert.equal((await stairNew(join(folder, "a"), "b")).code, 2);
  assert.equal((await stairNew("--app")).code, 2);
  assert.equal((await stairNew(join(folder, "a"), "--app", "x")).code, 2);
  assert.deepEqual(readdirSync(folder), []);
});

test("the package carries exactly the starter's files and the Compose file, also after the starter ran in place", () => {
  const generated = join(PACKAGE, "starter", ".next");
  const had = existsSync(generated);
  mkdirSync(generated, { recursive: true });
  writeFileSync(join(generated, "left-by-new-test"), "x");
  try {
    const [{ files }] = JSON.parse(execFileSync("npm", ["pack", "--dry-run", "--json"], { cwd: PACKAGE, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] })) as [{ files: { path: string }[] }];
    const paths = files.map(({ path }) => path);
    assert.deepEqual(paths.filter((path) => path.startsWith("starter/")).map((path) => path.slice(8)).sort(), STARTER_FILES);
    assert.deepEqual(paths.filter((path) => path.startsWith("local/")), ["local/compose.yaml", "local/seaweedfs-iam.json"]);
    assert.ok(!paths.some((path) => path.startsWith("test/") || path.startsWith("src/")));
  } finally {
    rmSync(had ? join(generated, "left-by-new-test") : generated, { recursive: true });
  }
});

const RELEASE = join(PACKAGE, "test", "fixtures", "release");
after(() => rmSync(join(RELEASE, ".stair"), { recursive: true, force: true }));

test("the release fixture compiles to a table, a Lake table, two functions and a pipeline", async () => {
  const loaded = await load(join(RELEASE, "stair"));
  const parts = compile(loaded);
  assert.deepEqual([...loaded.problems, ...checkBodies(loaded), ...parts.problems].map(formatProblem), []);
  assert.deepEqual(Object.keys(parts.tables).sort(), ["orders", "page_views", "pages"]);
  assert.deepEqual(parts.functions.map((f: { name: string }) => f.name), ["close_order", "note_page", "open_orders_for"]);
  assert.deepEqual(parts.pipelines.map((p: { name: string }) => p.name), ["page_stats"]);
});
