import { c, table } from "stairlabs/declare";

export const orders = table("orders", {
  id: c.bigint().key(),
  customer: c.text(),
  status: c.text(),
  total: c.double(),
  created_at: c.timestamptz(),
});

export const stock = table("stock", { sku: c.text().key(), on_hand: c.integer() });

export const auditLog = table("audit_log", {
  order_id: c.bigint(),
  event: c.text(),
  at: c.timestamptz(),
}).key("order_id", "event");
