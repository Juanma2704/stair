import { every, materializedView, onChange, pipeline } from "stairlabs/declare";

import { clicks } from "./tables";

export const twiceUrls = materializedView("twice_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const twice = pipeline([twiceUrls]);
export const twiceOnClicks = onChange(clicks, twice);
export const twiceDaily = every("24h", twice);
