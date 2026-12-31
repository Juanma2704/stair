import { c, write } from "stairlabs/declare";

import { orders } from "./tables";

export const closeByOrder = write({
  args: { order: c.bigint() },
  body: ({ order }) => orders.update({ status: "closed" }).where({ id: order }),
});
