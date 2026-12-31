import { every, materializedView, pipeline } from "stairlabs/declare";

export const quietUrls = materializedView("quiet_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const quiet = pipeline([quietUrls]);
export const quietHourly = every("1h", quiet);
