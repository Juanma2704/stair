import { c, fail, write } from "stairlabs/declare";

import { orders } from "./tables";

export const endsInFail = write({
  args: { wanted: c.bigint() },
  body: ({ wanted }) => [orders.where({ id: wanted }), fail("no", { unless: (eb) => eb.val(true) })] as never,
});
