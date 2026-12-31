import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const withNewTarget = query({
  args: { who: c.text() },
  body: function ({ who }) {
    void new.target;
    return orders.where({ customer: who });
  },
});
