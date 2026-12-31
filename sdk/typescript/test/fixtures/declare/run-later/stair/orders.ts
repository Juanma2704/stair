import { type WriteDecl, c, runAfter, runAt, table, write } from "stairlabs/declare";

import { sendReminder } from "./reminders";

export const orders = table("orders", { id: c.bigint().key(), buyer: c.text(), status: c.text() });

export const placeOrder = write({
  args: { order_no: c.bigint(), who: c.text(), remind_at: c.timestamptz() },
  body: ({ order_no, who, remind_at }) => [
    orders.insert({ id: order_no, buyer: who, status: "open" }),
    runAfter("15m", expireOrder, { order_no }),
    runAt(remind_at, sendReminder, { note: "it's due", order_no }),
    orders.where({ id: order_no }),
  ],
});

export const expireOrder = write({
  args: { order_no: c.bigint() },
  body: ({ order_no }) => orders.update({ status: "expired" }).where({ id: order_no, status: "open" }),
});

// It schedules itself, so its export needs a type.
export const poll: WriteDecl<{ turn: number }, void> = write({
  args: { turn: c.bigint() },
  body: ({ turn }) => runAfter("2d", poll, { turn }),
});
