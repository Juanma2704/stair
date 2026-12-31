import { sql, write } from "stairlabs/declare";

import { orders } from "./tables";

export const twoInOne = write({
  args: {},
  body: () => [orders.where({ status: sql<string>`'a'; delete from orders` }), orders.where({})],
});
