import { c, materializedView, onChange, pipeline, table } from "stairlabs/declare";

export const changedUrls = materializedView("changed_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const changed = pipeline([changedUrls]);
export const changedOnHidden = onChange([table("hidden", { id: c.bigint() })], changed);
