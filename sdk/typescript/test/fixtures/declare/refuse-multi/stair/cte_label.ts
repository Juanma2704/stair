import { write } from "stairlabs/declare";

export const cteAsLabel = write({
  args: {},
  body: (_args, db) => db.with("stock", (qb) => qb.selectFrom("orders").select("id")).selectFrom("stock").selectAll(),
});
