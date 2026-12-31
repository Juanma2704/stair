import { every, materializedView, pipeline } from "stairlabs/declare";

export const oneUrl = materializedView("one_url", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const empty = pipeline([oneUrl]);
export const emptyHourly = every("1h", empty);
