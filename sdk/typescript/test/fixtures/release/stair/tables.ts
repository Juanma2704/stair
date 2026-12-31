// Tables are labelled by the string passed in, never by the variable name.

import { c, lakeTable, table } from "stairlabs/declare";

export const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text().index(),
  status: c.text(),
  total: c.double(),
  created_at: c.timestamptz(),
}).dataset("sales");

export const pageViews = lakeTable("page_views", {
  path: c.text().notNull(),
  visitor: c.text(),
  at: c.timestamptz(),
})
  .appendOnly()
  .partitionBy("at");
