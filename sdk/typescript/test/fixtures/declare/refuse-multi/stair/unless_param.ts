import { c, fail, write } from "stairlabs/declare";

import { orders } from "./tables";

export const paramInUnless = write({
  args: { who: c.text() },
  body: ({ who }) => [fail("no", { unless: (eb) => eb.val(who ? true : false) }), orders.where({ status: who })],
});
