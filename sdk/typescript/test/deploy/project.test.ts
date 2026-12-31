// SPDX-License-Identifier: Apache-2.0
// `.stair/dev.json` on real files (P19.5 V13), and the names made from an app's folder (V14).

import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { newServerId } from "../../src/deploy/local.ts";
import { appName } from "../../src/deploy/new.ts";
import { type DevRecord, createDev, readDev, writeDev } from "../../src/deploy/project.ts";

const folder = () => mkdtempSync(join(tmpdir(), "stair-project-"));
const record = (dir: string) => join(dir, ".stair", "dev.json");
const ID = { server: "stair-shop-3fa9c1", password: "pw" };
const NEW: DevRecord = { where: "local", id: ID, project: null };
const READY: DevRecord = { where: "local", id: ID, project: { org: "o1", token: "t1" } };

test("no record reads as null, and a file of today as a named one", () => {
  const dir = folder();
  assert.equal(readDev(dir), null);
  mkdirSync(join(dir, ".stair"));
  writeFileSync(record(dir), JSON.stringify({ org: "dev-1" }));
  assert.deepEqual(readDev(dir), { where: "named", org: "dev-1" });
});

test("a named record is written as today, and a local one reads back with and without a project", () => {
  const dir = folder();
  writeDev(dir, { where: "named", org: "dev-1" });
  assert.equal(readFileSync(record(dir), "utf8"), '{\n  "org": "dev-1"\n}\n');
  for (const value of [NEW, READY]) {
    writeDev(dir, value);
    assert.deepEqual(readDev(dir), value);
  }
  assert.deepEqual(readdirSync(join(dir, ".stair")), ["dev.json"]);
});

test("a file that is no record throws with its path", () => {
  const dir = folder();
  mkdirSync(join(dir, ".stair"));
  writeFileSync(record(dir), "{}");
  assert.throws(() => readDev(dir), (error: Error) => error.message.includes(record(dir)));
});

test("only the owner reads the record, and git ignores its folder", { skip: process.platform === "win32" }, () => {
  for (const write of [writeDev, createDev]) {
    const dir = folder();
    writeFileSync(join(dir, ".gitignore"), "dist");
    write(dir, READY);
    assert.equal(statSync(record(dir)).mode & 0o777, 0o600);
    assert.equal(readFileSync(join(dir, ".gitignore"), "utf8"), "dist\n.stair/\n");
  }
});

test("a record is never written where git cannot be told to ignore it", () => {
  for (const write of [writeDev, createDev]) {
    const dir = folder();
    mkdirSync(join(dir, ".gitignore"));
    assert.throws(() => write(dir, READY));
    assert.deepEqual(readdirSync(dir), [".gitignore"]);
  }
});

test("createDev keeps a record that exists", () => {
  const dir = folder();
  assert.equal(createDev(dir, READY), true);
  assert.equal(createDev(dir, NEW), false);
  assert.deepEqual(readDev(dir), READY);
  assert.deepEqual(readdirSync(join(dir, ".stair")), ["dev.json"]);
});

test("the file that a crash left beside the record is not read and does not block", () => {
  const dir = folder();
  mkdirSync(join(dir, ".stair"));
  writeFileSync(`${record(dir)}.0123456789ab`, '{"org": "ha');
  assert.equal(readDev(dir), null);
  assert.equal(createDev(dir, NEW), true);
  assert.deepEqual(readDev(dir), NEW);
});

test("an app's name comes from its folder", () => {
  assert.equal(appName("MyShop"), "myshop");
  assert.equal(appName("/work/my shop!"), "my-shop");
  assert.equal(appName("-"), null);
  assert.equal(appName("日本"), null);
  assert.equal(appName("."), appName(process.cwd()));
  assert.equal(appName("a".repeat(80)), "a".repeat(56));
  assert.equal(appName(`${"a".repeat(55)} b`), "a".repeat(55));
});

test("a server's name is one that Docker accepts, and new each time", () => {
  for (const app of ["MyShop", "日本", "a".repeat(80)]) {
    const { server, password } = newServerId(app);
    assert.match(server, /^stair-[a-z0-9][a-z0-9-]*-[0-9a-f]{6}$/);
    assert.match(password, /^[0-9a-f]{64}$/);
    assert.notEqual(newServerId(app).server, server);
  }
  assert.match(newServerId("日本").server, /^stair-app-/);
});
