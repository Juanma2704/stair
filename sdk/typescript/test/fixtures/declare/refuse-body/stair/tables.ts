import { c, table } from "stairlabs/declare";

export const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text(),
  status: c.text(),
});
