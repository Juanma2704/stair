import { c, table } from "stairlabs/declare";

export const salesOrders = table("orders", {
  id: c.bigint().key(),
  customer: c.text().index(),
  status: c.text(),
  total: c.double(),
  created_at: c.timestamptz(),
}).dataset("sales");

export const people = table("customers", {
  id: c.bigint().key(),
  name: c.text().notNull(),
});
