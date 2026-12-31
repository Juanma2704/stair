import { every, materializedView, pipeline } from "stairlabs/declare";

export const lonelyUrls = materializedView("lonely_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const lonely = pipeline([lonelyUrls]);
export const lonelyHourly = every("1h", lonely);
