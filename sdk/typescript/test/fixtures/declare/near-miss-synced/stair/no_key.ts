import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const nokey = table("nokey", { key: ["customer_id"], from: scoreView });
