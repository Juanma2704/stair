// A synced table shows a view's rows, and the app edits them. Each refresh of the pipeline updates
// the rows and keeps the app's edits.

import { c, table, write } from "stairlabs/declare";

import { viewsPerPath } from "./views";

export const pages = table("pages", {
  key: ["path"],
  from: viewsPerPath,
  columns: { note: c.text() },
});

export const notePage = write({
  args: { page: c.text(), text: c.text() },
  body: ({ page, text }) => pages.update({ note: text }).where({ path: page }),
});
