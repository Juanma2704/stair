import { c, fail, sql, write } from "stairlabs/declare";

import { auditLog, orders } from "./tables";

export const placeOrder = write({
  args: { order_no: c.bigint(), buyer: c.text(), item: c.text(), qty: c.integer(), due: c.double() },
  body: ({ order_no, buyer, item, qty, due }, db) => [
    db
      .updateTable("stock")
      .set((eb) => ({ on_hand: eb("on_hand", "-", qty) }))
      .where("sku", "=", item),
    fail("out of stock", {
      unless: (eb) => eb.exists(eb.selectFrom("stock").select("sku").where("sku", "=", item).where("on_hand", ">=", 0)),
    }),
    orders.insert({ id: order_no, customer: buyer, status: "open", total: due, created_at: sql<string>`now()` }),
    auditLog.insert({ order_id: order_no, event: "placed", at: sql<string>`now()` }),
    orders.where({ id: order_no }),
  ],
});

export const closeAndLog = write({
  args: { order_no: c.bigint() },
  body: ({ order_no }, db) =>
    db
      .with("closed", (qb) => qb.updateTable("orders").set({ status: "closed" }).where("id", "=", order_no).returning("id"))
      .insertInto("audit_log")
      .columns(["order_id", "event", "at"])
      .expression((eb) => eb.selectFrom("closed").select(["id", sql<string>`'closed'`.as("event"), sql<string>`now()`.as("at")]))
      .returningAll(),
});
