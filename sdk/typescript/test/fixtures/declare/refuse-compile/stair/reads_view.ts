import { query } from "stairlabs/declare";

import "./weeks";

export const weeklyRows = query({ args: {}, body: (_args, db) => db.selectFrom("quiet_urls").select(["url"]) });
