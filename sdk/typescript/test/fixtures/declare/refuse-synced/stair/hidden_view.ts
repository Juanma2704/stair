import { materializedView, table } from "stairlabs/declare";

const hiddenView = materializedView("hidden_view", { body: (_run, db) => db.selectFrom("events").select(["customer_id"]) });

export const fromhidden = table("fromhidden", { key: ["customer_id"], from: hiddenView });
