import { fail, write } from "stairlabs/declare";

import { orders } from "./tables";

const MESSAGE = "closed";

export const constMessage = write({
  args: {},
  body: () => [fail(MESSAGE, { unless: (eb) => eb.val(true) }), orders.where({})],
});
