import { query, runAfter, write } from "stairlabs/declare";

import { orders } from "./tables";

export const readOrders = query({ args: {}, body: () => orders.where({}) });

export const laterTarget = write({ args: {}, body: () => runAfter("1m", readOrders as never, {}) });
