import { type DatabaseOf, every, materializedView, pipeline, sql } from "stairlabs/declare";

import type { events } from "./tables";

export const scoreView = materializedView("score_view", {
  body: (_run, db) =>
    db
      .withTables<DatabaseOf<[typeof events]>>()
      .selectFrom("events")
      .select((eb) => [
        "customer_id",
        eb.cast<number>(eb.fn.countAll(), "bigint").as("events_90d"),
        eb.cast<string>(sql`case when count(*) > 9 then 'high' else 'low' end`, "text").as("risk"),
      ])
      .groupBy("customer_id"),
});

export const churnView = materializedView("churn_view", {
  body: (_run, db) => db.selectFrom("score_view").select(["customer_id", "risk"]).where("events_90d", "=", 0),
});

export const scores = pipeline([churnView, scoreView]);
export const scoresHourly = every("1h", scores);
