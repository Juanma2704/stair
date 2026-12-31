import { c, lakeTable, table } from "stairlabs/declare";

import { churnView, scoreView } from "./views";

export const events = lakeTable("events", { customer_id: c.bigint(), kind: c.text(), at: c.timestamptz() }).appendOnly();

export const customerScore = table("customer_score", {
  key: ["customer_id"],
  from: scoreView,
  columns: { note: c.text(), owner: c.text().index() },
})
  .dataset("sales")
  .index(["events_90d"])
  .index(["risk", "owner"], { where: "risk = 'high'" })
  .moveEdits("tier", "risk")
  .moveEdits("grade", "risk");

// No column of its own.
export const churned = table("churned", { key: ["customer_id"], from: churnView });

// A plain table may have columns with these names, because no column is a view.
export const mail = table("mail", { key: c.bigint().key(), from: c.text(), columns: c.integer() });
