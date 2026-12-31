import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const paramIf = query({
  args: { who: c.text() },
  body: ({ who }) => {
    if (who) {
      return orders.where({ customer: who });
    }
    return orders.where({ status: "open" });
  },
});
