import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const movelive = table("movelive", { key: ["customer_id"], from: scoreView }).moveEdits("customer_id", "kind");
