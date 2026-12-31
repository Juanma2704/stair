import { c, lakeTable, table } from "stairlabs/declare";

export const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text(),
  status: c.text(),
});

export const clicks = lakeTable("clicks", {
  user_id: c.bigint().notNull(),
  url: c.text(),
}).appendOnly();
