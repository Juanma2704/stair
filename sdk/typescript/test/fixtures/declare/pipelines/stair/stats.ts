import { c, every, materializedView, onChange, pipeline, write } from "stairlabs/declare";

import { clicks, seen, visits } from "./tables";

// `busy_urls` reads `url_counts`, which sorts after it, with no order written down.
export const busyUrls = materializedView("busy_urls", {
  body: (_run, db) => db.selectFrom("url_counts").selectAll().where("hits", ">", 100),
});

export const urlCounts = materializedView("url_counts", {
  body: (run, db) =>
    db
      .selectFrom("clicks")
      .select((eb) => ["url", eb.cast(eb.fn.countAll(), "bigint").as("hits"), eb.cast(run.time, "timestamptz").as("counted_at")])
      .where("at", "<", run.time)
      .groupBy("url"),
});

export const urlStats = pipeline([urlCounts, busyUrls]);
export const urlStatsHourly = every("1h", urlStats, { offset: "5m" });

export const usersSeen = materializedView("users_seen", {
  body: (_run, db) => db.selectFrom("visits").select((eb) => ["user_id", eb.cast(eb.fn("date_trunc", [eb.val("day"), "at"]), "timestamptz").as("day"), eb.cast("at", "timestamp").as("plain")]),
});

export const seenStats = pipeline([usersSeen]);
export const seenStatsOnChange = onChange([visits, clicks], seenStats);

export const forget = write({
  args: { who: c.bigint(), why: c.text() },
  body: ({ who }) => seen.delete().where({ user_id: who }),
});
export const forgetNightly = every("1d", forget, { offset: "3h", args: { why: "nightly", who: 7 } });

export const forgetAll = write({ args: {}, body: () => seen.delete().where({}) });
export const forgetAllMonthly = every("30d", forgetAll);
