import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const viaRelative = { table: orders };

export const orderById = query({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => orders.where({ id: wanted }),
});
