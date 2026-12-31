import { c, query } from "stairlabs/declare";

import { orders } from "@/stair/tables";

export const viaAlias = { table: orders };

export const ordersOf = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who }),
});
