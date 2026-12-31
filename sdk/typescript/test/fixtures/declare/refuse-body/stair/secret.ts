import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

const KEY = process.env.SECRET ?? "";

export const withSecret = query({
  args: { who: c.text() },
  body: () => orders.where({ customer: KEY }),
});
