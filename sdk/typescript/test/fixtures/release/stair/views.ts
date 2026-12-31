// A view says what it computes, a pipeline groups views, and a binding says when they refresh.

import { type DatabaseOf, materializedView, onChange, pipeline } from "stairlabs/declare";

import { pageViews } from "./tables";

export const viewsPerPath = materializedView("views_per_path", {
  body: (_run, db) =>
    db
      // Types the rows from the tables that the view reads, and so the synced table's in pages.ts.
      .withTables<DatabaseOf<[typeof pageViews]>>()
      .selectFrom("page_views")
      .select((eb) => ["path", eb.cast<number>(eb.fn.countAll(), "bigint").as("views")])
      .groupBy("path"),
});

export const pageStats = pipeline([viewsPerPath]);

export const pageStatsOnNewViews = onChange(pageViews, pageStats);
