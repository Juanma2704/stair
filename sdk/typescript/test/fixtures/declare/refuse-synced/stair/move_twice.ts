import { every, materializedView, pipeline, table } from "stairlabs/declare";

export const wideView = materializedView("wide_view", { body: (_run, db) => db.selectFrom("events").select(["customer_id", "kind", "kind as sort"]) });
export const wide = pipeline([wideView]);
export const wideHourly = every("1h", wide);

export const movetwice = table("movetwice", { key: ["customer_id"], from: wideView }).moveEdits("old_kind", "kind").moveEdits("old_kind", "sort");
