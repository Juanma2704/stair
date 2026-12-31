import { every, materializedView, pipeline } from "stairlabs/declare";

export const sharedUrls = materializedView("shared_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const holdsIt = pipeline([sharedUrls]);
export const holdsItHourly = every("1h", holdsIt);
