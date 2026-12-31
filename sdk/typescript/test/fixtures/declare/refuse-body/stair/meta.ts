import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const withMeta = query({
  args: { who: c.text() },
  body: () => orders.where({ customer: import.meta.url }),
});
