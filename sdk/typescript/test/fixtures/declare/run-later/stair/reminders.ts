import { c, table, write } from "stairlabs/declare";

export const reminders = table("reminders", { order_id: c.bigint().key(), text: c.text() });

export const sendReminder = write({
  args: { order_no: c.bigint(), note: c.text() },
  body: ({ order_no, note }) => reminders.insert({ order_id: order_no, text: note }),
});
