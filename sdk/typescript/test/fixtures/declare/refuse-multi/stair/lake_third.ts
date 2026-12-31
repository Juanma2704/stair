import { write } from "stairlabs/declare";

import { orders } from "./tables";

export const lakeThird = write({
  args: {},
  body: (_args, db) => [orders.where({}), orders.where({}), db.selectFrom("clicks").selectAll(), orders.where({})],
});
