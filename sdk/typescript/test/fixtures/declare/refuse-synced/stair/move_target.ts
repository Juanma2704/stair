import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const movetarget = table("movetarget", { key: ["customer_id"], from: scoreView }).moveEdits("old_kind", "sort" as never);
