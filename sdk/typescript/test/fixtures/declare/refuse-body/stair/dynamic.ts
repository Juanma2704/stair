import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export const withImport = query({
  args: { who: c.text() },
  body: ({ who }) => {
    void import("./helpers");
    return orders.where({ customer: who });
  },
});
