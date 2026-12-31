import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const paramEquals = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ status: who == null ? "none" : "some" }),
});
