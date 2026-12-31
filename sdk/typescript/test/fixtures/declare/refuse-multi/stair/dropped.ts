import { c, write } from "stairlabs/declare";

import { orders } from "./tables";

export const droppedStatement = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => {
    orders.delete().where({ id: wanted });
    return orders.where({ id: wanted });
  },
});
