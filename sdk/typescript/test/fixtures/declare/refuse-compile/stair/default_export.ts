import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

export default query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who }),
});
