import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const fromhidden = table("fromhidden", { key: ["customer_id"], from: scoreView });
