import { every, materializedView, pipeline } from "stairlabs/declare";

export const weeklyUrls = materializedView("weekly_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const weekly = pipeline([weeklyUrls]);

export const weeklyEveryWeek = every("7w", weekly);
