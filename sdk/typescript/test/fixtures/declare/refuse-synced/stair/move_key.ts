import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const movekey = table("movekey", { key: ["customer_id"], from: scoreView }).moveEdits("old_id", "customer_id" as never);
