// SPDX-License-Identifier: Apache-2.0
// SQL printing (V38, PD6): arguments print as their names, other constants as quoted literals,
// and `returns` follows the selection. Declarations are built in memory; nothing is loaded.

import assert from "node:assert/strict";
import { test } from "node:test";

import { built } from "../fixtures/declare/built.ts";

built();
const { c, fail, query, runAfter, runAt, sql, table, write } = await import("../../dist/declare/index.js");
const { printFunction } = await import("../../dist/deploy/sql.js");

const orders = table("orders", { id: c.bigint().key(), customer: c.text(), status: c.text(), note: c.text() });
const known = new Map([
  [
    "orders",
    {
      kind: "operational",
      columns: new Map([
        ["id", "bigint"],
        ["customer", "text"],
        ["status", "text"],
        ["note", "text"],
      ]),
    },
  ],
]);
const allow = new Set(["count", "lower"]);

test("a short-form read prints the argument by name and a string as a quoted literal", () => {
  const decl = query({ args: { who: c.text() }, body: ({ who }) => orders.where({ customer: who, status: "it's open" }) });
  const entry = printFunction("open_for", "query", decl, known, allow);
  assert.equal(entry.sql, `select * from "orders" where "customer" = who and "status" = 'it''s open'`);
  assert.equal(entry.returns, "setof orders");
  assert.equal(entry.volatility, "stable");
});

test("an insert prints every value; numbers, booleans and null stay bare", () => {
  const decl = write({
    args: { who: c.text() },
    body: ({ who }, db) => db.insertInto("orders").values({ id: 7, customer: who, status: null, note: "true" }),
  });
  const entry = printFunction("add_order", "write", decl, known, allow);
  assert.equal(entry.sql, `insert into "orders" ("id", "customer", "status", "note") values (7, who, null, 'true')`);
  assert.equal(entry.returns, "void");
  assert.equal(entry.volatility, "volatile");
});

test("a projection returns table columns; one aggregate returns a one-column table", () => {
  const projection = query({ args: {}, body: (_args, db) => db.selectFrom("orders").select(["id", "status"]) });
  assert.deepEqual(printFunction("ids", "query", projection, known, allow).returns, {
    table: [
      { name: "id", type: "bigint" },
      { name: "status", type: "text" },
    ],
  });
  const count = query({ args: {}, body: (_args, db) => db.selectFrom("orders").select((eb) => eb.fn.countAll().as("n")) });
  assert.deepEqual(printFunction("n", "query", count, known, allow).returns, { table: [{ name: "n", type: "bigint" }] });
});

test("a write function with returningAll returns setof its table", () => {
  const decl = write({
    args: { wanted: c.bigint() },
    body: ({ wanted }, db) => db.deleteFrom("orders").where("id", "=", wanted).returningAll(),
  });
  const entry = printFunction("drop_order", "write", decl, known, allow);
  assert.equal(entry.sql, `delete from "orders" where "id" = wanted returning *`);
  assert.equal(entry.returns, "setof orders");
});

test("a computed column without a cast is refused", () => {
  const decl = query({ args: {}, body: (_args, db) => db.selectFrom("orders").select((eb) => [eb.fn("lower", ["status"]).as("s"), "id"]) });
  assert.throws(() => printFunction("lowered", "query", decl, known, allow), /column "s" needs a type/);
});

test("an argument outside the eight types is refused", () => {
  const decl = query({ args: { day: c.date() }, body: () => orders.where({ status: "open" }) });
  assert.throws(() => printFunction("by_day", "query", decl, known, allow), /parameter "day" has type date/);
});

test("a write function's statements print in order as one body; the last one gives the result", () => {
  const decl = write({
    args: { wanted: c.bigint(), who: c.text() },
    body: ({ wanted, who }, db) => [
      orders.update({ status: "won", note: null }).where({ id: wanted }),
      db.insertInto("orders").values({ id: 8, customer: who }).returningAll(),
    ],
  });
  const entry = printFunction("win", "write", decl, known, allow);
  assert.equal(
    entry.sql,
    `update "orders" set "status" = 'won', "note" = null where "id" = wanted;\ninsert into "orders" ("id", "customer") values (8, who) returning *`,
  );
  assert.equal(entry.returns, "setof orders");
});

test("every statement of a write function is checked, and an empty list is refused", () => {
  const undeclared = write({
    args: {},
    body: (_args, db) => [db.deleteFrom("ghosts"), db.deleteFrom("orders")],
  });
  assert.throws(() => printFunction("sweep", "write", undeclared, known, allow), /table "ghosts" is not declared/);
  const empty = write({ args: {}, body: () => [] as never });
  assert.throws(() => printFunction("nothing", "write", empty, known, allow), /returns no statement/);
});

const { loadCore } = await import("../../dist/runtime.js");
const { functionAllowlist } = await import("../../dist/core.js");

test("`fail` prints a guarded call, doubles a quote, and takes its allowlist from the core", () => {
  const decl = write({
    args: { wanted: c.bigint() },
    body: ({ wanted }) => [
      fail("it's gone", { unless: (eb) => eb.exists(eb.selectFrom("orders").select("id").where("id", "=", wanted)) }),
      orders.where({ id: wanted }),
    ],
  });
  loadCore();
  const core = new Set<string>(functionAllowlist());
  assert.ok(core.has("stair_util.fail"));
  const entry = printFunction("must_exist", "write", decl, known, core);
  assert.equal(
    entry.sql,
    `select stair_util.fail('it''s gone') where not coalesce((exists (select "id" from "orders" where "id" = wanted)), false);\nselect * from "orders" where "id" = wanted`,
  );
  assert.equal(entry.returns, "setof orders");
  assert.throws(() => printFunction("must_exist", "write", decl, known, allow), /`stair_util.fail` is not allowed/);
});

test("a CTE name is not a table, and a read CTE prints in a `query`", () => {
  const decl = query({
    args: {},
    body: (_args, db) =>
      db
        .with("open", (qb) => qb.selectFrom("orders").select(["id"]))
        .selectFrom("open")
        .select((eb) => eb.cast(eb.ref("id"), "bigint").as("id")),
  });
  assert.match(printFunction("open_ids", "query", decl, known, allow).sql, /^with "open" as /);
});

test("a `;` inside quotes prints", () => {
  const decl = query({ args: {}, body: () => orders.where({ status: sql<string>`concat_ws('; ', customer, note)` }) });
  const entry = printFunction("joined", "query", decl, known, new Set(["concat_ws"]));
  assert.equal(entry.sql, `select * from "orders" where "status" = concat_ws('; ', customer, note)`);
});

test("a `query` refuses a list, and a `;` outside quotes is refused", () => {
  const list = query({ args: {}, body: () => [orders.where({})] as never });
  assert.throws(() => printFunction("listed", "query", list, known, allow), /returns one statement, not a list/);
  const two = query({ args: {}, body: () => orders.where({ status: sql<string>`'a'; drop table orders` }) });
  assert.throws(() => printFunction("two", "query", two, known, allow), /holds `;`/);
  // An apostrophe in a comment opens no string.
  const commented = query({ args: {}, body: () => orders.where({ status: sql<string>`'a' -- it's\n; drop table orders -- '` }) });
  assert.throws(() => printFunction("commented", "query", commented, known, allow), /holds `;`/);
  // A quote inside `$$` or after `\` in `E''` does not pair the way a plain string does.
  for (const status of [sql<string>`$$'$$; drop table orders -- '`, sql<string>`E'\\''; drop table orders -- '`]) {
    const hidden = query({ args: {}, body: () => orders.where({ status }) });
    assert.throws(() => printFunction("hidden", "query", hidden, known, allow), /holds `;`/);
  }
});

test("a run-later prints one call: its arguments in the target's order, its delay as an interval", () => {
  const target = write({ args: { id: c.bigint(), note: c.text() }, body: ({ id }) => orders.delete().where({ id }) });
  const names = new Map<object, string>([[target, "clean_up"]]);
  const all = new Set(["stair_util.run_later", "jsonb_build_object", "now"]);
  const text = (later: unknown) =>
    printFunction("f", "write", write({ args: { who: c.text() }, body: () => later as never }), known, all, names);

  const entry = text(runAfter("15m", target, { note: "it's", id: 7 }));
  assert.equal(entry.sql, `select stair_util.run_later('clean_up', jsonb_build_object('id', 7, 'note', 'it''s'), now() + interval '15 minutes')`);
  assert.equal(entry.returns, "void");
  // A day is 24 hours, whatever the server's time zone does that day.
  assert.match(text(runAfter("2d", target, { note: "x", id: 7 })).sql, /interval '48 hours'\)$/);
  assert.match(text(runAfter("0s", target, { note: "x", id: 7 })).sql, /interval '0 seconds'\)$/);
  assert.match(text(runAt("2027-01-05T10:00:00Z", target, { note: "x", id: 7 })).sql, /, '2027-01-05T10:00:00Z'\)$/);
  assert.match(text(runAt(sql<string>`due_at`, target, { note: "x", id: 7 })).sql, /, due_at\)$/);

  assert.throws(() => text(runAfter("1.5h", target, { note: "x", id: 7 })), /"1.5h" is not a duration/);
  assert.throws(() => text(runAfter("1h", target, { id: 7 } as never)), /do not fit "clean_up": note/);
  assert.throws(() => text(runAfter("1h", orders as never, {})), /is not an exported `write`/);
});

test("a short read takes the client's filters, an order and a limit", () => {
  const decl = query({
    args: { who: c.text(), after: c.bigint() },
    body: ({ who, after }) =>
      orders.where({ customer: who }).gt("id", after).neq("status", "void").in("note", ["a", "b"]).order("id", { desc: true, nulls: "last" }).limit(50),
  });
  assert.equal(
    printFunction("latest", "query", decl, known, allow).sql,
    `select * from "orders" where "customer" = who and "id" > after and "status" != 'void' and "note" in ('a', 'b') order by "id" desc nulls last limit 50`,
  );
});

test("a table starts a read with order or limit, and a delete takes more filters", () => {
  const latest = query({ args: {}, body: () => orders.order("id").limit(5) });
  assert.equal(printFunction("first", "query", latest, known, allow).sql, `select * from "orders" order by "id" asc limit 5`);
  const purge = write({ args: { before: c.bigint() }, body: ({ before }) => orders.delete().where({ status: "closed" }).lt("id", before) });
  assert.equal(printFunction("purge", "write", purge, known, allow).sql, `delete from "orders" where "status" = 'closed' and "id" < before`);
});

test("fail takes a read that has to find a row", () => {
  const decl = write({
    args: { order_no: c.bigint() },
    body: ({ order_no }) => [fail("not found", { unless: orders.where({ id: order_no }) }), orders.where({ id: order_no })],
  });
  assert.equal(
    printFunction("check", "write", decl, known, new Set([...allow, "stair_util.fail", "coalesce"])).sql,
    `select stair_util.fail('not found') where not coalesce((exists (select * from "orders" where "id" = order_no)), false);\nselect * from "orders" where "id" = order_no`,
  );
  const empty = query({ args: {}, body: () => orders.where({}).in("id", []) });
  assert.throws(() => printFunction("none", "query", empty, known, allow), /matches no row/);
});
