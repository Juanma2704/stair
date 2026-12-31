// The types of synced tables (P19.3 PD3, P12.48 ST1): compiled with no diagnostics by
// test/declare/types.test.ts, which also removes each expectation line in turn.

import type { Client } from "stairlabs";
import { type DatabaseOf, type RowOf, c, every, materializedView, onChange, pipeline, query, table, write } from "stairlabs/declare";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function expectType<T extends true>(_proof?: T): void {}

const orders = table("orders", { id: c.bigint().key(), customer: c.text() });

export const scoreView = materializedView("score_view", {
  body: (_run, db) =>
    db
      .withTables<DatabaseOf<[typeof orders]>>()
      .selectFrom("orders")
      .select((eb) => ["customer", eb.cast<number>(eb.fn.countAll(), "bigint").as("orders_90d")])
      .groupBy("customer"),
});
export const scores = pipeline([scoreView]);
export const scoresHourly = every("1h", scores);

export const customerScore = table("customer_score", { key: ["customer"], from: scoreView, columns: { note: c.text() } })
  .dataset("sales")
  .index(["orders_90d", "note"])
  .moveEdits("total", "orders_90d");

// A key column is not null, any other column may be.
type Row = RowOf<(typeof customerScore)["columns"]>;
expectType<Equal<Row, { customer: string; orders_90d: number | null; note: string | null }>>();
expectType<Equal<DatabaseOf<[typeof customerScore, typeof orders]>["customer_score"], Row>>();

const bare = table("bare", { key: ["customer"], from: scoreView });
expectType<Equal<RowOf<(typeof bare)["columns"]>, { customer: string; orders_90d: number | null }>>();

// An untyped `selectAll()` has no known names, so any key and any own column pass here.
export const everything = materializedView("everything", { body: (_run, db) => db.selectFrom("orders").selectAll() });
export const loose = table("loose", { key: ["customer"], from: everything, columns: { note: c.text() } });

// A plain table keeps these three names for columns.
const mail = table("mail", { key: c.bigint().key(), from: c.text(), columns: c.integer() });
expectType<Equal<RowOf<(typeof mail)["columns"]>, { key: number; from: string | null; columns: number | null }>>();

export const noteOf = query({ args: { who: c.text() }, body: ({ who }) => customerScore.where({ customer: who }) });
export const setNote = write({
  args: { who: c.text(), note: c.text() },
  body: ({ who, note }) => customerScore.update({ note, orders_90d: 3 }).where({ customer: who }),
});

export async function read(client: Client): Promise<void> {
  const { rows } = await client.table(customerScore).select("*").limit(1);
  expectType<Equal<(typeof rows)[number]["note"], string | null>>();
  await client.table(orders).select("*").limit(1);
}

// @ts-expect-error a key column that the view does not return
table("wrong_key", { key: ["customer_id"], from: scoreView });

// @ts-expect-error the pipeline fills a column that the view returns
table("two_owners", { key: ["customer"], from: scoreView, columns: { orders_90d: c.bigint() } });

// @ts-expect-error edits move only to a column of the view
customerScore.moveEdits("total", "note");

// @ts-expect-error edits never move to a key column
customerScore.moveEdits("total", "customer");

// @ts-expect-error a value of another type
customerScore.update({ orders_90d: "three" });

// @ts-expect-error a pipeline never watches a table that a pipeline fills
onChange(customerScore, scores);
