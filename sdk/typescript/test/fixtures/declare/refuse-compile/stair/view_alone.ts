import { materializedView } from "stairlabs/declare";

export const lonelyUrls = materializedView("lonely_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });
