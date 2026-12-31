import { every, materializedView, pipeline } from "stairlabs/declare";

// `orders` is a table's label.
export const ordersView = materializedView("orders", { body: (_run, db) => db.selectFrom("clicks").select(["url"]) });

export const ordersPipeline = pipeline([ordersView]);
export const ordersPipelineHourly = every("1h", ordersPipeline);
