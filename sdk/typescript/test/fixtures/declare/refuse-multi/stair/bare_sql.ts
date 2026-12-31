import { sql, write } from "stairlabs/declare";

import { orders } from "./tables";

export const bareSql = write({
  args: {},
  body: () => [sql`delete from orders`, orders.where({})] as never,
});
