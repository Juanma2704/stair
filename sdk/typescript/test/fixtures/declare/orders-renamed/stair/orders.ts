import { c, query, write } from "stairlabs/declare";

import { salesOrders as orders } from "./tables";

export const openOrdersFor = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who, status: "open" }),
});

export const closeOrder = write({
  args: { order_id: c.bigint() },
  body: ({ order_id }) => orders.update({ status: "closed" }).where({ id: order_id }),
});

export const openOrderCount = query({
  args: {},
  body: (_args, db) =>
    db
      .selectFrom("orders")
      .select((eb) => eb.fn.countAll().as("n"))
      .where("status", "=", "open"),
});

export const totalsByCustomer = query({
  args: { since: c.timestamptz() },
  body: ({ since }, db) =>
    db
      .selectFrom("orders")
      .select((eb) => ["customer", eb.cast(eb.fn.sum("total"), "double precision").as("spent")])
      .where("created_at", ">=", since)
      .groupBy("customer"),
});
