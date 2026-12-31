import { table } from "stairlabs/declare";

export const byName = table("by_name", { key: ["customer_id"], from: "score_view" } as never);
