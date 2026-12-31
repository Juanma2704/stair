// The column checks of a table with known columns, and of a body that names its tables (P19.10 D7,
// D8): compiled with no diagnostics by test/declare/types.test.ts, which also removes each
// expectation line in turn.

import type { Client } from "stairlabs";
import { type DatabaseOf, c, lakeTable, materializedView, query, table, write } from "stairlabs/declare";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function expectType<T extends true>(_proof?: T): void {}

const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text().notNull(),
  total: c.double(),
  meta: c.jsonb().notNull(),
});

// A key column is never null, on a lake table too.
const events = lakeTable("events", { id: c.bigint(), kind: c.text() }).key("id");

export async function lake(client: Client): Promise<void> {
  await client.table(events).insert([{ id: 1 }]);
  // @ts-expect-error an insert with no key column
  await client.table(events).insert([{}]);
}

/** As `stair gen types` writes them: every column of an insert is optional. */
type Database = {
  tables: { orders: { Row: { id: number; customer: string; total: number | string | null }; Insert: { id?: number; customer?: string } } };
  functions: {};
};

export async function declared(client: Client): Promise<void> {
  const t = client.table(orders);

  const all = await t.select();
  expectType<Equal<(typeof all.rows)[number]["total"], number | null>>();
  const star = await t.select("*");
  expectType<Equal<typeof star.rows, typeof all.rows>>();
  // A filter and an order may name a column that the read does not select.
  const some = await t.select("id,customer").eq("total", 3).order("total");
  expectType<Equal<(typeof some.rows)[number], { id: number; customer: string }>>();
  const spaced = await t.select("id, customer");
  expectType<Equal<(typeof spaced.rows)[number], { id: number; customer: string }>>();
  // A `jsonb` column is optional in an insert, also when it is not null.
  await t.insert([{ id: 1, customer: "ana" }]);
  await t.upsert([{ id: 1, customer: "ana", total: null }], { onConflict: ["id"] });
  await t.update({ total: 2 }).eq("id", 1).is("total", null).in("customer", ["ana"]).like("customer", "a%");
  await t.delete().eq("id", 1);

  // @ts-expect-error a missing required column
  await t.insert([{}]);
  // @ts-expect-error an upsert needs the never-null columns too
  await t.upsert([{ id: 1 }]);
  // @ts-expect-error an unknown column in the list
  await t.select("id,custmer");
  // @ts-expect-error an unknown column
  await t.select("custmer");
  // @ts-expect-error a column that the read did not select
  some.rows[0]?.total;
  // @ts-expect-error a filter on an unknown column
  await t.select().eq("custmer", "a");
  // @ts-expect-error a filter value of another type
  await t.select().eq("id", "abc");
  // @ts-expect-error `= null` matches no row
  await t.select().eq("total", null);
  // @ts-expect-error a list value of another type
  await t.select().in("id", ["abc"]);
  // @ts-expect-error an order by an unknown column
  await t.select().order("nope");
  // @ts-expect-error a pattern on an unknown column
  await t.select().like("nope", "a%");
  // @ts-expect-error a conflict on an unknown column
  await t.upsert([{ id: 1, customer: "ana" }], { onConflict: ["nope"] });
  // @ts-expect-error an update of a value of another type
  await t.update({ total: "three" }).eq("id", 1);
  // @ts-expect-error an update filtered by an unknown column
  await t.update({ total: 2 }).eq("custmer", "a");
  // @ts-expect-error a delete filtered by a value of another type
  await t.delete().eq("id", "abc");
}

export async function generated(client: Client<Database>): Promise<void> {
  const t = client.table("orders");
  await t.insert([{}]);
  await t.select("id").eq("total", "NaN");
  // @ts-expect-error an unknown column of a generated table
  await t.select().eq("custmer", "a");
}

export async function untyped(client: Client): Promise<void> {
  const t = client.table("orders");
  const { rows } = await t.select("id,customer").eq("anything", 1).order("nope");
  expectType<Equal<(typeof rows)[number], Record<string, unknown>>>();
  await t.insert([{}]);
}

export const totals = query({
  args: { since: c.text() },
  tables: [orders],
  body: ({ since }, db) => db.selectFrom("orders").select("customer").where("customer", ">=", since),
});

export const add = write({
  args: { id: c.bigint(), customer: c.text() },
  tables: [orders],
  body: ({ id, customer }, db) => db.insertInto("orders").values({ id, customer, meta: null }),
});

export const perCustomer = materializedView("per_customer", {
  tables: [orders],
  body: (_run, db) => db.selectFrom("orders").select("customer").groupBy("customer"),
});

// With no `tables`, a body compiles as before, and `withTables` stays valid.
export const loose = query({ args: {}, body: (_args, db) => db.selectFrom("whatever").selectAll() });
export const old = query({ args: {}, body: (_args, db) => db.withTables<DatabaseOf<[typeof orders]>>().selectFrom("orders").select("id") });

export const short = write({ args: { id: c.bigint() }, body: ({ id }) => orders.insert({ id, customer: "ana" }) });

export const noRequired = write({
  args: {},
  // @ts-expect-error a short insert with no required column
  body: () => orders.insert({}),
});

export const wrongTable = query({
  args: {},
  tables: [orders],
  // @ts-expect-error a table that `tables` does not name
  body: (_args, db) => db.selectFrom("ordrs").selectAll(),
});

export const wrongColumn = query({
  args: {},
  tables: [orders],
  // @ts-expect-error an unknown column in a body
  body: (_args, db) => db.selectFrom("orders").select("custmer"),
});

export const wrongValue = write({
  args: {},
  tables: [orders],
  // @ts-expect-error a value of another type in a body
  body: (_args, db) => db.insertInto("orders").values({ id: 1, customer: 2, meta: null }),
});

export const wrongView = materializedView("wrong_view", {
  tables: [orders],
  // @ts-expect-error a view reads a table that `tables` does not name
  body: (_run, db) => db.selectFrom("ordrs").selectAll(),
});
