import { c, table } from "stairlabs/declare";

import { scoreView } from "./views";

export const moveown = table("moveown", { key: ["customer_id"], from: scoreView, columns: { note: c.text() } }).moveEdits("old_note", "kind");
