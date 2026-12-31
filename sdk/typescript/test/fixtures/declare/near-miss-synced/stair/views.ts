import { c, every, lakeTable, materializedView, pipeline } from "stairlabs/declare";

export const events = lakeTable("events", { customer_id: c.bigint(), kind: c.text() }).appendOnly();

export const scoreView = materializedView("score_view", { body: (_run, db) => db.selectFrom("events").select(["customer_id", "kind"]) });
export const scores = pipeline([scoreView]);
export const scoresHourly = every("1h", scores);
