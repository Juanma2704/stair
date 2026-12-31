import { table } from "stairlabs/declare";

import { scoreView } from "./views";

export const nokey = table("nokey", { key: [], from: scoreView });
