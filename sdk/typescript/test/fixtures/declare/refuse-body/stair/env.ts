import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const fromEnv = query({
  args: { who: c.text() },
  body: () => orders.where({ customer: process.env.CUSTOMER }),
});
