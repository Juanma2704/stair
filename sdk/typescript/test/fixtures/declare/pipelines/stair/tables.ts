import { c, lakeTable, table } from "stairlabs/declare";

export const clicks = lakeTable("clicks", {
  user_id: c.bigint().notNull(),
  url: c.text(),
  at: c.timestamptz(),
})
  .appendOnly()
  .partitionBy("at");

export const seen = table("seen", { user_id: c.bigint().key() });

export const visits = lakeTable("visits", { user_id: c.bigint(), at: c.timestamptz() }).appendOnly();
