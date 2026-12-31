import { c, query, write } from "stairlabs/declare";

import { customerScore } from "./tables";

export const scoreOf = query({ args: { customer: c.bigint() }, body: ({ customer }) => customerScore.where({ customer_id: customer }) });

export const setRisk = write({
  args: { customer: c.bigint(), level: c.text(), why: c.text() },
  body: ({ customer, level, why }) => customerScore.update({ risk: level, note: why }).where({ customer_id: customer }),
});
