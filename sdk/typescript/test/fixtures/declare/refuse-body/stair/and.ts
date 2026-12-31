import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const paramAnd = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who && "ana" }),
});
