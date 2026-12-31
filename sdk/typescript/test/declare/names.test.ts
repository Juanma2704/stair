// SPDX-License-Identifier: Apache-2.0
// D1's naming rule (V34): `nameOf` turns an export name into the name of a function, a pipeline or a schedule.

import assert from "node:assert/strict";
import { test } from "node:test";

import { nameOf } from "../../src/declare/brand.ts";

test("nameOf inserts _ before an upper-case letter after a lower-case letter or digit", () => {
  assert.equal(nameOf("openOrdersFor"), "open_orders_for");
  assert.equal(nameOf("v2Rows"), "v2_rows");
  assert.equal(nameOf("orders"), "orders");
  assert.equal(nameOf("getHTTPCode"), "get_httpcode");
});

test("the compiler names functions, pipelines and schedules with nameOf, from the same export names", async () => {
  const { built } = await import("../fixtures/declare/built.ts");
  built();
  const declare = await import("../../dist/declare/index.js");
  const { compile } = await import("../../dist/deploy/compile.js");
  const { c, every, materializedView, pipeline, query, table, write } = declare;
  const orders = table("orders", { id: c.bigint().key(), status: c.text() });
  const exportNames = ["openOrdersFor", "v2Rows", "orders", "getHTTPCode"];
  const exports = exportNames.map((name) => ({
    file: "stair/names.ts",
    line: 1,
    name,
    kind: "query",
    value: query({ args: {}, body: () => orders.where({ status: "open" }) }),
  }));
  const ids = materializedView("order_ids", { body: (_run: unknown, db: any) => db.selectFrom("orders").select(["id"]) });
  const nightly = pipeline([ids]);
  const sweep = write({ args: {}, body: () => orders.delete().where({}) });
  const loaded = {
    project: "/",
    folder: "/stair",
    files: [],
    modules: [],
    problems: [],
    exports: [
      { file: "stair/tables.ts", line: 1, name: "ordersTable", kind: "table", value: orders },
      ...exports,
      { file: "stair/flows.ts", line: 1, name: "idsView", kind: "materializedView", value: ids },
      { file: "stair/flows.ts", line: 2, name: "nightlyIds", kind: "pipeline", value: nightly },
      { file: "stair/flows.ts", line: 3, name: "nightlyIdsEveryDay", kind: "binding", value: every("24h", nightly) },
      { file: "stair/flows.ts", line: 4, name: "sweep", kind: "write", value: sweep },
      { file: "stair/flows.ts", line: 5, name: "sweepEveryDay", kind: "binding", value: every("24h", sweep) },
    ],
  };
  const parts = compile(loaded, []);
  assert.deepEqual(parts.problems, []);
  assert.deepEqual(
    parts.functions.map((f: { name: string }) => f.name),
    [...exportNames, "sweep"].map(nameOf).sort(),
  );
  assert.deepEqual(
    parts.pipelines.map((w: { name: string }) => w.name),
    [nameOf("nightlyIds")],
  );
  assert.deepEqual(
    parts.schedules.map((w: { name: string }) => w.name),
    [nameOf("sweepEveryDay")],
  );
});
