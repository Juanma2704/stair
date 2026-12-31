import { every, materializedView, pipeline } from "stairlabs/declare";

export const chicken = materializedView("chicken", { body: (_run, db) => db.selectFrom("egg").select(["id"]) });
export const egg = materializedView("egg", { body: (_run, db) => db.selectFrom("chicken").select(["id"]) });

export const coop = pipeline([chicken, egg]);
export const coopHourly = every("1h", coop);
