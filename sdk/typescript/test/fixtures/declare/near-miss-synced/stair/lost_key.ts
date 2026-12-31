import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const lostkey = table("lostkey", { key: ["customer_id"], from: scoreView });
