import { query } from "stairlabs/declare";

export const allClicks = query({
  args: {},
  body: (_args, db) => db.selectFrom("clicks").selectAll(),
});
