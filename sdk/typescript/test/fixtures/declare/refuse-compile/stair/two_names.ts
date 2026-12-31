import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const byCustomer = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who }),
});

export { byCustomer as ordersByCustomer };
