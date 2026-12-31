import { query, sql } from "stairlabs/declare";

export const sleepy = query({
  args: {},
  body: (_args, db) => db.selectFrom("orders").select(sql<number>`pg_sleep(1)`.as("slept")),
});
