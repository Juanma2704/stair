// Functions are named from their exports: `openOrdersFor` becomes `open_orders_for`.

import { c, query, write } from "stairlabs/declare";

import { orders } from "./tables";

export const openOrdersFor = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who, status: "open" }),
});

export const closeOrder = write({
  args: { order_id: c.bigint() },
  body: ({ order_id }) => orders.update({ status: "closed" }).where({ id: order_id }),
});
