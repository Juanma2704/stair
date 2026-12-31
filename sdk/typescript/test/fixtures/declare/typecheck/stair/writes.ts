// The types of list-form write functions (P19.3 PD25, PD27): compiled with no diagnostics by
// test/declare/types.test.ts, which also removes each expectation line in turn.

import { type ApiFromModule, type Client, anyApi } from "stairlabs";
import { type RowOf, type WriteDecl, c, fail, query, runAfter, runAt, table, write } from "stairlabs/declare";

const orders = table("orders", { id: c.bigint().key(), status: c.text() });
type Row = RowOf<(typeof orders)["columns"]>;

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function expectType<T extends true>(_proof?: T): void {}

const guard = fail("x", { unless: (eb) => eb.exists(eb.selectFrom("orders").select("id")) });

const endsInShortWrite = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => [orders.where({ id: wanted }), guard, orders.update({ status: "closed" }).where({ id: wanted })],
});

const endsInKyselyWrite = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }, db) => [orders.delete().where({ id: wanted }), db.insertInto("orders").values({ id: wanted })],
});

const endsInRead = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => [
    orders.update({ status: "closed" }).where({ id: wanted }),
    fail("not found", { unless: (eb) => eb.exists(eb.selectFrom("orders").select("id").where("id", "=", wanted)) }),
    orders.where({ id: wanted }),
  ],
});

const every = query({ args: {}, body: () => orders.where({}) });
const writes = { endsInShortWrite, endsInKyselyWrite, endsInRead, every, guard, helper: 3 };
const api = anyApi as { orders: ApiFromModule<typeof writes> };

export async function replies(client: Client): Promise<void> {
  const shortWrite = await client.write(api.orders.endsInShortWrite, { wanted: 1 });
  expectType<Equal<typeof shortWrite, null>>();
  const kyselyWrite = await client.write(api.orders.endsInKyselyWrite, { wanted: 1 });
  expectType<Equal<typeof kyselyWrite, null>>();
  const read = await client.write(api.orders.endsInRead, { wanted: 1 });
  expectType<Equal<typeof read, Row[]>>();
  // A call with no arguments takes none.
  const all = await client.query(api.orders.every);
  expectType<Equal<typeof all, Row[]>>();
  // @ts-expect-error an argument of another type
  await client.write(api.orders.endsInRead, { wanted: "seven" });
  // @ts-expect-error a missing argument
  await client.write(api.orders.endsInRead);
  // @ts-expect-error a `write` is no query
  await client.query(api.orders.endsInRead, { wanted: 1 });
  // @ts-expect-error a `query` is no write
  await client.write(api.orders.every);
  // @ts-expect-error an export that is no function is absent
  api.orders.helper;
}

// A filtered short write replies nothing, and a short read with filters replies rows.
const endsInFilteredWrite = write({ args: { before: c.bigint() }, body: ({ before }) => orders.delete().where({}).lt("id", before) });
const latest = query({ args: {}, body: () => orders.order("id", { desc: true }).limit(5) });
const filteredApi = anyApi as { orders: ApiFromModule<{ endsInFilteredWrite: typeof endsInFilteredWrite; latest: typeof latest }> };

export async function filtered(client: Client): Promise<void> {
  const removed = await client.write(filteredApi.orders.endsInFilteredWrite, { before: 1 });
  expectType<Equal<typeof removed, null>>();
  const rows = await client.query(filteredApi.orders.latest);
  expectType<Equal<typeof rows, Row[]>>();
}

// @ts-expect-error a filter on an unknown column
orders.where({}).gt("nope", 1);
// @ts-expect-error a filter value of another type
orders.where({}).gt("id", "one");
// @ts-expect-error an insert takes no filter
orders.insert({ id: 1 }).eq("id", 1);

const endsInRunLater = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => [orders.delete().where({ id: wanted }), runAfter("15m", endsInRead, { wanted })],
});
expectType<Equal<typeof endsInRunLater, WriteDecl<{ wanted: number }, void>>>();

export const runLaterInside = write({
  args: { wanted: c.bigint(), at: c.timestamptz() },
  body: ({ wanted, at }) => [runAt(at, endsInRead, { wanted }), orders.where({ id: wanted })],
});
expectType<Equal<typeof runLaterInside, WriteDecl<{ wanted: number; at: string }, Row>>>();

export const schedulesItself: WriteDecl<{ turn: number }, void> = write({
  args: { turn: c.bigint() },
  body: ({ turn }) => runAfter("1h", schedulesItself, { turn }),
});

// @ts-expect-error an argument of another type
runAfter("1h", endsInRead, { wanted: "seven" });

// @ts-expect-error a missing argument
runAfter("1h", endsInRead, {});

// @ts-expect-error only a `write` can run later
runAfter("1h", query({ args: {}, body: () => orders.where({}) }), {});

export const endsInFail = write({
  args: {},
  // @ts-expect-error a list ends in the statement that gives the reply, never in a `fail`
  body: () => [orders.where({}), guard],
});

export const listInQuery = query({
  args: {},
  // @ts-expect-error a `query` returns one statement
  body: () => [orders.where({}), orders.where({})],
});

// @ts-expect-error `unless` returns a condition, never a string
export const stringCondition = fail("x", { unless: () => "no" });
