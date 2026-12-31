import { c, table } from "stairlabs/declare";

import { scoreView } from "./views";

export const ownnotnull = table("ownnotnull", { key: ["customer_id"], from: scoreView, columns: { note: c.text().notNull() } });
