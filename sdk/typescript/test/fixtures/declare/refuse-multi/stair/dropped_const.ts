import { c, write } from "stairlabs/declare";

import { orders } from "./tables";

export const droppedConst = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => {
    const removal = orders.delete().where({ id: wanted });
    const read = orders.where({ id: wanted });
    return [read];
  },
});
