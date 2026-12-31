import { c, write } from "stairlabs/declare";

import { orders, stock } from "./tables";

export const shadowSecond = write({
  args: { on_hand: c.integer() },
  body: ({ on_hand }) => [orders.where({}), stock.where({ on_hand })],
});
