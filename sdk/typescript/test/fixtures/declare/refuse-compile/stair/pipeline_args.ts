import { every, materializedView, pipeline } from "stairlabs/declare";

export const argUrls = materializedView("arg_urls", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const withArgs = pipeline([argUrls]);
export const withArgsHourly = every("1h", withArgs, { args: {} } as never);
