import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const lostkey = table("lostkey", { key: ["customer"] as never[], from: scoreView });
