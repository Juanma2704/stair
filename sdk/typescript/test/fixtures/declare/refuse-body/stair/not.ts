import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const paramNot = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ status: !who ? "none" : "some" }),
});
