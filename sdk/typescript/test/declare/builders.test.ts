// SPDX-License-Identifier: Apache-2.0
// The declaration builders (V33, PD2): every builder returns frozen, branded data, touches no
// network or clock, and records nothing at module level.

import assert from "node:assert/strict";
import { test } from "node:test";

import { BRAND } from "../../src/declare/brand.ts";
import {
  brandOf,
  c,
  every,
  fail,
  lakeTable,
  materializedView,
  onChange,
  pipeline,
  query,
  retired,
  runAfter,
  runAt,
  sql,
  table,
  write,
} from "../../src/declare/index.ts";

/** Runs `build` with `fetch` and the clock replaced by functions that fail the test. */
function noIo<T>(build: () => T): T {
  const saved = { fetch: globalThis.fetch, now: Date.now };
  const refuse = () => {
    throw new Error("a builder touched the network or the clock");
  };
  globalThis.fetch = refuse as unknown as typeof globalThis.fetch;
  Date.now = refuse;
  try {
    return build();
  } finally {
    globalThis.fetch = saved.fetch;
    Date.now = saved.now;
  }
}

test("every builder returns a frozen object with the brand, and touches no fetch or clock", () => {
  const built = noIo(() => {
    const orders = table("orders", { id: c.bigint().key(), status: c.text().index() }).dataset("sales").key("id");
    const clicks = lakeTable("clicks", { id: c.bigint(), at: c.timestamptz() }).appendOnly().partitionBy("at");
    const openOrdersFor = query({
      args: { who: c.text() },
      body: ({ who }) => orders.where({ status: who }),
    });
    const closeOrder = write({
      args: { id: c.bigint() },
      body: ({ id }) => orders.update({ status: "closed" }).where({ id }),
    });
    const totals = materializedView("totals", {
      body: (run, db) => db.selectFrom("clicks").select("id").where("at", ">", run.time),
    });
    const stats = pipeline([totals]);
    return {
      table: orders,
      lakeTable: clicks,
      retired: retired("old_orders"),
      query: openOrdersFor,
      write: closeOrder,
      materializedView: totals,
      pipeline: stats,
      binding: onChange(clicks, stats),
      every: every("1d", closeOrder, { offset: "1h", args: { id: 1 } }),
    };
  });

  for (const [kind, value] of Object.entries(built)) {
    assert.ok(Object.isFrozen(value), `${kind} is frozen`);
    const expected = kind === "every" ? "binding" : kind;
    assert.equal(brandOf(value), expected, kind);
    assert.equal((value as Record<symbol, unknown>)[BRAND], expected);
  }
  assert.equal(built.table.label, "orders");
  assert.equal(built.table.datasetName, "sales");
  assert.deepEqual(built.table.keyColumns, ["id"]);
  assert.equal(built.lakeTable.appendOnlyWrite, true);
  assert.equal(built.lakeTable.partitionColumn, "at");
  assert.deepEqual(built.binding.on, { change: [built.lakeTable] });
  assert.deepEqual(built.every.on, { every: "1d", offset: "1h" });
  assert.deepEqual(built.every.args, { id: 1 });
});

test("a modifier returns a new declaration and leaves the old one as it was", () => {
  const plain = table("orders", { id: c.bigint() });
  const keyed = plain.key("id");

  assert.notEqual(plain, keyed);
  assert.deepEqual(plain.keyColumns, []);
  assert.deepEqual(keyed.keyColumns, ["id"]);
  assert.ok(Object.isFrozen(c.text().key()));
});

test("a column name that looks like an integer is refused", () => {
  assert.throws(() => table("t", { "1": c.text() }), /looks like an integer/);
  assert.doesNotThrow(() => table("t", { "01": c.text(), a1: c.text() }));
});

test("a short form keeps a Param in its value position, and sql is Kysely's tag", () => {
  const orders = table("orders", { id: c.bigint().key(), status: c.text() });
  const who = sql<string>`who`;

  const read = orders.where({ status: who });

  assert.equal(read.op, "select");
  assert.equal(read.table, "orders");
  assert.equal(read.where.status, who);
  assert.ok(Object.isFrozen(read));
});

test("a body runs only when the compiler calls it", () => {
  let ran = false;
  query({
    args: {},
    body: () => {
      ran = true;
      return table("t", { id: c.bigint() }).where({});
    },
  });
  assert.equal(ran, false);
});

test("a run-later is frozen body data with no brand", () => {
  const target = write({ args: { id: c.bigint() }, body: ({ id }) => runAfter("1h", target as never, { id } as never) });
  const after = runAfter("15m", target, { id: 1 });
  assert.ok(Object.isFrozen(after) && Object.isFrozen(after.at) && Object.isFrozen(after.args));
  assert.deepEqual(after, { op: "later", at: { after: "15m" }, target, args: { id: 1 } });
  assert.deepEqual(runAt("2027-01-05", target, { id: 1 }).at, { time: "2027-01-05" });
  assert.equal(brandOf(after), undefined);
});

test("`fail` is frozen body data with no brand", () => {
  const unless = () => sql<boolean>`true`;
  const stop = fail("x", { unless });
  assert.ok(Object.isFrozen(stop));
  assert.deepEqual(stop, { op: "fail", message: "x", unless });
  assert.equal(brandOf(stop), undefined);
});

test("a synced table keeps its view, its own columns and each move, and every modifier gives a new one", () => {
  const view = materializedView("score_view", { body: (_run, db) => db.selectFrom("clicks").select(["id"]) });
  const first = table("customer_score", { key: ["id" as never], from: view, columns: { note: c.text() } });
  const moved = first.dataset("sales").index(["note"]).moveEdits("tier", "id" as never).moveEdits("tier", "risk" as never);
  assert.equal(brandOf(moved), "table");
  assert.equal(moved.from, view);
  assert.deepEqual(Object.keys(moved.ownColumns), ["note"]);
  assert.deepEqual(moved.keyColumns, ["id"]);
  assert.deepEqual(moved.movedEdits, [["tier", "id"], ["tier", "risk"]]);
  assert.deepEqual([first.movedEdits, first.indexes, first.datasetName], [[], [], undefined]);
  assert.ok(Object.isFrozen(moved) && Object.isFrozen(moved.movedEdits) && Object.isFrozen(moved.ownColumns));
  const read = moved.where({ note: "x" });
  assert.deepEqual([read.op, read.table, read.where, read.filters, read.orderBy], ["select", "customer_score", { note: "x" }, [], []]);
});
