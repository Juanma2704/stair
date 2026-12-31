import { c, table } from "stairlabs/declare";

export const ordersAgain = table("orders", {
  id: c.bigint().key(),
});
