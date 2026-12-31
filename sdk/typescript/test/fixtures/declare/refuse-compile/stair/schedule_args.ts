import { c, every, write } from "stairlabs/declare";

import { orders } from "./tables";

export const dropOrder = write({ args: { wanted: c.bigint() }, body: ({ wanted }) => orders.delete().where({ id: wanted }) });

export const dropOrderDaily = every("1d", dropOrder, { args: { wnated: 7 } } as never);
