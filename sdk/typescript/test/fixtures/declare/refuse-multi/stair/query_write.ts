import { query } from "stairlabs/declare";

export const writingQuery = query({
  args: {},
  body: (_args, db) =>
    db
      .with("made", (qb) => qb.insertInto("orders").values({ id: 1 }).returningAll())
      .selectFrom("made")
      .selectAll(),
});
