import { c, lakeTable, table } from "stairlabs/declare";

export const orders = table("orders", { id: c.bigint().key(), status: c.text() });

export const stock = table("stock", { sku: c.text().key(), on_hand: c.integer() });

export const clicks = lakeTable("clicks", { id: c.bigint(), at: c.timestamptz() }).appendOnly();
