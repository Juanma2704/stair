// The types of views, pipelines and bindings (P19.3 D4): compiled with no diagnostics by
// test/declare/types.test.ts, which also removes each expectation line in turn.

import {
  type DatabaseOf,
  type ViewDecl,
  c,
  every,
  lakeTable,
  materializedView,
  onChange,
  pipeline,
  query,
  table,
  write,
} from "stairlabs/declare";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function expectType<T extends true>(_proof?: T): void {}

const orders = table("orders", { id: c.bigint().key(), customer: c.text() });
const clicks = lakeTable("clicks", { url: c.text() }).appendOnly();

// `withTables` types the rows of a view from the tables that it reads.
export const perCustomer = materializedView("per_customer", {
  body: (_run, db) =>
    db
      .withTables<DatabaseOf<[typeof orders]>>()
      .selectFrom("orders")
      .select((eb) => ["customer", eb.cast<number>(eb.fn.countAll(), "bigint").as("orders")])
      .groupBy("customer"),
});
expectType<Equal<typeof perCustomer, ViewDecl<{ customer: string | null; orders: number }>>>();

export const stats = pipeline([perCustomer]);
export const drop = write({ args: { id: c.bigint() }, body: ({ id }) => orders.delete().where({ id }) });
export const dropAll = write({ args: {}, body: () => orders.delete().where({}) });

export const hourly = every("1h", stats, { offset: "5m" });
export const dropDaily = every("1d", drop, { args: { id: 7 } });
export const dropAllDaily = every("1d", dropAll);
export const onOrders = onChange(orders, stats);
export const onBoth = onChange([orders, clicks], stats);

// @ts-expect-error a function with arguments needs `args`
every("1d", drop);

// @ts-expect-error an argument of another type
every("1d", drop, { args: { id: "seven" } });

// @ts-expect-error a pipeline takes no `args`
every("1h", stats, { args: {} });

// @ts-expect-error a `query` runs on no schedule
every("1d", query({ args: {}, body: () => orders.where({}) }));

// @ts-expect-error `onChange` starts a pipeline, never a function
onChange(orders, dropAll);

// @ts-expect-error `onChange` watches tables, never a view
onChange(perCustomer, stats);
