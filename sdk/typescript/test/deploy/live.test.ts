// SPDX-License-Identifier: Apache-2.0
// What is not live yet (V5): each state word of the server in its group, and what the code declares.

import assert from "node:assert/strict";
import { test } from "node:test";

import type { Compiled } from "../../src/deploy/compile.ts";
import { declared, progress } from "../../src/deploy/live.ts";

const NOTES = { kind: "table", name: "notes" };
const NOTES_OF = { kind: "function", name: "notes_of" };
const row = (of: { kind: string; name: string }, state: string, detail = "") => ({ ...of, state, detail });

test("live objects are in no group", () => {
  assert.deepEqual(progress([NOTES, NOTES_OF], [row(NOTES, "live"), row(NOTES_OF, "live")]), { pending: [], failed: [], unknown: [] });
});

test("pending, missing, an unheard word and no row are pending", () => {
  for (const state of [[row(NOTES, "pending")], [row(NOTES, "missing")], [row(NOTES, "warming")], []]) {
    assert.deepEqual(progress([NOTES], state), { pending: [NOTES], failed: [], unknown: [] });
  }
});

test("failed, retired and abandoned objects are failed, with their row", () => {
  for (const word of ["failed", "retired", "abandoned"]) {
    const state = [row(NOTES, word, "why")];
    assert.deepEqual(progress([NOTES], state), { pending: [], failed: state, unknown: [] });
  }
});

test("a row of an object the code does not declare changes nothing", () => {
  const old = { kind: "table", name: "old" };
  assert.deepEqual(progress([NOTES], [row(old, "failed"), row(NOTES, "live")]), { pending: [], failed: [], unknown: [] });
});

test("an unknown row covers its object, and with no name only its own kind", () => {
  const one = row(NOTES, "unknown", "timeout");
  assert.deepEqual(progress([NOTES, NOTES_OF], [one, row(NOTES_OF, "live")]), { pending: [], failed: [], unknown: [one] });
  const all = row({ kind: "table", name: "" }, "unknown", "timeout");
  const more = { kind: "table", name: "more" };
  assert.deepEqual(progress([NOTES, more, NOTES_OF], [all]), { pending: [NOTES_OF], failed: [], unknown: [all] });
  assert.deepEqual(progress([NOTES], [all, row(NOTES, "live")]), { pending: [], failed: [], unknown: [] });
});

test("the code declares its tables and functions, and no pipeline", () => {
  const parts = { tables: { notes: {} }, functions: [{ name: "notes_of" }], pipelines: [{ name: "totals" }], retired: ["old"], problems: [] };
  assert.deepEqual(declared(parts as unknown as Compiled), [NOTES, NOTES_OF]);
});
