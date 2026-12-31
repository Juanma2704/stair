import { sql, write } from "stairlabs/declare";

import { orders } from "./tables";

export const sleepFirst = write({
  args: {},
  body: () => [orders.where({ status: sql<string>`pg_sleep(1)` }), orders.where({})],
});
