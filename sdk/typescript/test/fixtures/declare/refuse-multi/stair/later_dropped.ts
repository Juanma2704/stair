import { runAfter, write } from "stairlabs/declare";

import { orders } from "./tables";
import { laterOk } from "./later_ok";

export const laterDropped = write({
  args: {},
  body: () => {
    runAfter("1m", laterOk, { id: 1 });
    return orders.where({});
  },
});
