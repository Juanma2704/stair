// SPDX-License-Identifier: Apache-2.0
// Row types of a declared table (P19.3 D1): a column is nullable unless it is `notNull` or part
// of the key. The assertions are types, so `tsc` checks them.

import { test } from "node:test";

import type { ArgsOf, RowOf } from "../../src/declare/index.ts";
import { c, table } from "../../src/declare/index.ts";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
const holds = <T extends true>(): T | undefined => undefined;

test("a column is nullable unless notNull or part of the key", () => {
  const deals = table("deals", { id: c.text(), org: c.text().key(), title: c.text().notNull(), next_step: c.text() }).key("id");
  type Row = RowOf<(typeof deals)["columns"]>;
  holds<Equal<Row["id"], string>>();
  holds<Equal<Row["org"], string>>();
  holds<Equal<Row["title"], string>>();
  holds<Equal<Row["next_step"], string | null>>();
  // An argument is never null.
  holds<Equal<ArgsOf<{ who: ReturnType<typeof c.text> }>, { who: string }>>();
});
