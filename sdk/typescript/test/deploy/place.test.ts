// SPDX-License-Identifier: Apache-2.0
// Where `stair dev` works (P19.5 V12): each row of the program's table.

import assert from "node:assert/strict";
import { test } from "node:test";

import { place } from "../../src/deploy/dev.ts";
import { type DevRecord, UsageError } from "../../src/deploy/project.ts";

const LOCAL: DevRecord = { where: "local", id: { server: "stair-shop-3fa9c1", password: "pw" }, project: null };
const NAMED: DevRecord = { where: "named", org: "dev-1" };
const SET = { STAIR_URL: "http://stair.test" };

test("a local record is local, whatever else is given", () => {
  for (const env of [SET, {}]) {
    for (const start of ["next dev", undefined]) {
      assert.equal(place(LOCAL, env, start), "local");
    }
  }
});

test("a named record is named, needs STAIR_URL and refuses --start", () => {
  assert.equal(place(NAMED, SET, undefined), "named");
  assert.throws(() => place(NAMED, SET, "next dev"), UsageError);
  assert.throws(() => place(NAMED, {}, "next dev"), UsageError);
  assert.throws(() => place(NAMED, {}, undefined), (error) => error instanceof UsageError && error.message.includes("STAIR_URL"));
});

test("with no record, --start or no STAIR_URL is local", () => {
  assert.equal(place(null, SET, "next dev"), "local");
  assert.equal(place(null, {}, "next dev"), "local");
  assert.equal(place(null, {}, undefined), "local");
  assert.equal(place(null, { STAIR_URL: "" }, undefined), "local");
  assert.equal(place(null, SET, undefined), "named");
});
