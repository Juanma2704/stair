import { c, query } from "stairlabs/declare";

import { orders } from "./tables";

const LIMIT = 10;
const LIMITS = { status: "open", tags: ["a", "b"], on: true, none: null };

export const withLiterals = query({
  args: { who: c.text() },
  body: ({ who }) => orders.where({ customer: who, status: LIMITS.status, id: LIMIT }),
});
