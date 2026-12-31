import { runAfter, write } from "stairlabs/declare";

import { laterOk } from "./later_ok";

export const laterArgs = write({ args: {}, body: () => runAfter("1m", laterOk, { idd: 1 } as never) });
