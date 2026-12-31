// Each file here is the file of the same name in refuse-compile with the mistake put right.

import { c, lakeTable, table } from "stairlabs/declare";

export const clicks = lakeTable("clicks", { url: c.text() }).appendOnly();
export const orders = table("orders", { id: c.bigint().key() });
