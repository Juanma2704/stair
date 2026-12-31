import { c, table } from "stairlabs/declare";

export const customerScore = table("customer_score", { key: ["customer_id"], columns: { note: c.text() } } as never);
