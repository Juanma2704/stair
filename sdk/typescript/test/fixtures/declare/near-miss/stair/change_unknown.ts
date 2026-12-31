import { materializedView, onChange, pipeline } from "stairlabs/declare";

import { orders } from "./tables";

export const changedUrls = materializedView("changed_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const changed = pipeline([changedUrls]);
export const changedOnHidden = onChange([orders], changed);
