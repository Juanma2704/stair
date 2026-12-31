// SPDX-License-Identifier: Apache-2.0
import { c, table } from "stairlabs/declare";

/** A new column goes last, and may be null in the rows that exist. */
export const notes = table("notes", {
  id: c.text().key(),
  owner: c.text().notNull().index(),
  body: c.text().notNull(),
  created_at: c.timestamptz().notNull(),
});
