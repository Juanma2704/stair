import { c, table } from "stairlabs/declare";

import { scoreView } from "./views";

export const ownkey = table("ownkey", { key: ["customer_id"], from: scoreView, columns: { note: c.text().key() } });
