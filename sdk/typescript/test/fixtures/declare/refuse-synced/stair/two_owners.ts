import { c, table } from "stairlabs/declare";

import { scoreView } from "./views";

export const twoowners = table("twoowners", { key: ["customer_id"], from: scoreView, columns: { kind: c.text() } as never });
