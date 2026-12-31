import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const byStatus = query({
  args: { status: c.text() },
  body: ({ status }) => orders.where({ status }),
});
