import { every, materializedView, pipeline } from "stairlabs/declare";

export const ghostUrls = materializedView("ghost_urls", { body: (_run, db) => db.selectFrom("ghosts").select(["url"]) });

export const ghosts = pipeline([ghostUrls]);
export const ghostsHourly = every("1h", ghosts);
