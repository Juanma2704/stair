import { every, materializedView, onChange, pipeline, table } from "stairlabs/declare";

import { events, scoreView } from "./views";

export const shown = table("shown", { key: ["customer_id"], from: scoreView });

export const readsShown = materializedView("reads_shown", { body: (_run, db) => db.selectFrom("score_view").select(["customer_id"]) });
export const readers = pipeline([readsShown]);
export const readersHourly = every("1h", readers);

export const watching = materializedView("watching", { body: (_run, db) => db.selectFrom("events").select(["customer_id"]) });
export const watchers = pipeline([watching]);
export const watchersOnShown = onChange(events, watchers);
