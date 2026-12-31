import { c, table } from "stairlabs/declare";

export const notes = table("notes", {
  id: c.bigint().key(),
  body: c.text(),
});

const drafts = table("drafts", {
  id: c.bigint().key(),
});
