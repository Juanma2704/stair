import { c, query } from "stairlabs/declare";
import { shout } from "./helpers";
import { orders } from "./tables";

export const withHelper = query({
  args: { who: c.text() },
  body: () => orders.where({ customer: shout("ana") }),
});
